package com.orderflow.payment.application;

import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.orderflow.events.EventData;
import com.orderflow.events.EventEnvelope;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.PaymentFailedV1;
import com.orderflow.events.PaymentSucceededV1;
import com.orderflow.messaging.outbox.OutboxAppender;
import com.orderflow.payment.domain.FailureReason;
import com.orderflow.payment.domain.GatewayOutcome;
import com.orderflow.payment.domain.Payment;

/**
 * Cobra la orden cuyo stock quedó reservado y escribe el evento de salida en el outbox, todo en
 * la MISMA transacción (invariante 1). Si la saga de la orden ya venció, no la cobra. Lo llama el
 * listener a través del {@code IdempotentHandler}, que además mete en esa transacción la marca de
 * deduplicación.
 *
 * <p>Los dos desenlaces producen evento. Un cobro que falla en silencio deja la orden esperando
 * en INVENTORY_RESERVED hasta el timeout de saga, con el stock apartado sin motivo.
 *
 * <p>Que el gateway no responda no es un desenlace: no dice que el cobro fallara, dice que no se
 * sabe. Tampoco lo es que el circuit breaker no deje llamarlo (ADR-014). En los dos casos se
 * lanza, la transacción se revierte con su marca de deduplicación y el mensaje pasa por los
 * escalones de retry. Si los agota acaba en la DLQ, y la orden sí se queda esperando hasta el
 * timeout de saga (tarea 3.7).
 *
 * <p>Una orden vencida no se cobra (ADR-017). El cobro empieza tomando el cerrojo de la orden, el
 * mismo que el vencimiento ({@link OrderLock}), y si encuentra la lápida hace ack sin llamar al
 * gateway. El cerrojo pone en fila también dos cobros de la misma orden que lleguen a la vez con
 * distinto {@code message_id}.
 *
 * <p><b>Límite honesto:</b> la llamada al gateway ocurre <i>dentro</i> de la transacción de base
 * de datos. Con el simulador —que es local y no tiene efectos fuera del proceso— eso es exacto.
 * Contra un proveedor real no lo sería: cobrar y comitear no pueden ser atómicos, así que la
 * garantía pasa a ser at-least-once hacia el gateway y la deduplicación la hace el proveedor con
 * la clave de idempotencia que le mandamos (aquí, el {@code orderId}). Es el mismo límite que
 * documenta {@code IdempotentHandler} para el envío de correo.
 */
@Service
public class ChargePaymentService {

    private static final Logger log = LoggerFactory.getLogger(ChargePaymentService.class);

    static final String SOURCE = "/orderflow/payment-service";
    static final String AGGREGATE_TYPE = "payment";

    private final OrderLock orderLock;
    private final PaymentRepository payments;
    private final TimedOutOrderRepository timedOutOrders;
    private final PaymentGateway gateway;
    private final OutboxAppender outbox;

    public ChargePaymentService(
            OrderLock orderLock,
            PaymentRepository payments,
            TimedOutOrderRepository timedOutOrders,
            PaymentGateway gateway,
            OutboxAppender outbox) {
        this.orderLock = orderLock;
        this.payments = payments;
        this.timedOutOrders = timedOutOrders;
        this.gateway = gateway;
        this.outbox = outbox;
    }

    @Transactional
    public void charge(EventEnvelope<InventoryReservedV1> incoming) {
        InventoryReservedV1 reserva = incoming.data();
        UUID orderId = reserva.orderId();
        // Antes de mirar nada: si el vencimiento de esta orden está en curso, se espera a que
        // comitee y se lee su lápida. Sin el cerrojo no se vería, y se cobraría (ADR-017)
        orderLock.lock(orderId);

        // Segunda línea de defensa: si processed_message no atrapó el duplicado, el
        // UNIQUE (order_id) haría fallar el INSERT. Comprobarlo aquí lo convierte en un no-op
        // en vez de en una violación de constraint que acabaría en la DLQ.
        if (payments.existsForOrder(orderId)) {
            log.info("La orden {} ya tenía intento de cobro; no se cobra dos veces", orderId);
            return;
        }
        // La orden venció antes de que llegara su reserva: el cobro esperaba en un escalón de
        // retry, o inventario reservó tarde. Sin evento: la saga ya no espera este cobro
        if (timedOutOrders.isTimedOut(orderId)) {
            log.info("La orden {} venció antes de cobrarse; no se cobra", orderId);
            return;
        }

        ChargeRequest peticion = new ChargeRequest(orderId, reserva.amount(), reserva.currency());
        switch (gateway.charge(peticion)) {
            case GatewayOutcome.Authorized autorizado -> {
                Payment payment = Payment.succeeded(
                        orderId, reserva.amount(), reserva.currency(), autorizado.authorizationCode());
                payments.save(payment);
                append(
                        incoming,
                        orderId,
                        new PaymentSucceededV1(
                                orderId, payment.id(), payment.amount(), autorizado.authorizationCode()));
                log.info("Cobro {} autorizado para la orden {}", payment.id(), orderId);
            }
            case GatewayOutcome.Declined rechazado -> {
                if (rechazado.reason().isRetriable()) {
                    throw new GatewayUnavailableException(orderId, rechazado.reason());
                }
                Payment payment = Payment.failed(orderId, reserva.amount(), reserva.currency(), rechazado.reason());
                payments.save(payment);
                append(
                        incoming,
                        orderId,
                        new PaymentFailedV1(
                                orderId,
                                toContract(rechazado.reason()),
                                rechazado.reason().isRetriable()));
                log.info("Cobro rechazado para la orden {}: {}", orderId, rechazado.reason());
            }
            // El circuito abierto tampoco es un desenlace: no se intentó cobrar. Mismo trato que el
            // timeout, al escalón de retry y sin evento (ADR-014).
            case GatewayOutcome.NotAttempted noIntentado -> throw GatewayUnavailableException.circuitOpen(orderId);
        }
    }

    /** El dominio no importa el contrato de eventos (invariante 4): la traducción vive aquí. */
    private static PaymentFailedV1.Reason toContract(FailureReason reason) {
        return switch (reason) {
            case CARD_DECLINED -> PaymentFailedV1.Reason.CARD_DECLINED;
            case INSUFFICIENT_FUNDS -> PaymentFailedV1.Reason.INSUFFICIENT_FUNDS;
            case GATEWAY_TIMEOUT -> PaymentFailedV1.Reason.GATEWAY_TIMEOUT;
        };
    }

    /**
     * Encadena el evento de salida con el de entrada: la correlación es la de la saga y la
     * causación, el id del mensaje que se está procesando.
     */
    private <T extends EventData> void append(EventEnvelope<InventoryReservedV1> incoming, UUID orderId, T data) {
        EventEnvelope<T> envelope = EventEnvelope.of(
                SOURCE, "order/" + orderId, data, incoming.correlationId(), incoming.id(), incoming.traceparent());
        outbox.append(envelope, AGGREGATE_TYPE, orderId.toString());
    }
}
