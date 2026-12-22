package com.orderflow.payment.application;

import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.orderflow.events.EventEnvelope;
import com.orderflow.events.OrderTimedOutV1;
import com.orderflow.events.PaymentRefundedV1;
import com.orderflow.messaging.outbox.OutboxAppender;
import com.orderflow.payment.domain.Payment;
import com.orderflow.payment.domain.PaymentStatus;
import com.orderflow.payment.domain.Refund;
import com.orderflow.payment.domain.RefundOutcome;

/**
 * La saga de la orden venció (RF-11): payment deshace lo que hizo, o se asegura de no hacerlo
 * después (RF-09, ADR-017). Una orden vencida no se confirma nunca, así que su cobro sobra.
 *
 * <ul>
 *   <li>Siempre deja la lápida: un {@code inventory.reserved.v1} que llegue después no se cobra.
 *       Pasa cuando el cobro esperaba en un escalón de retry, o cuando inventario reservó tarde.
 *   <li>Si ya se cobró, lo devuelve entero y avisa con {@code payment.refunded.v1}.
 *   <li>Si el cobro falló, no hay dinero que devolver. Si ya se devolvió, no se devuelve dos veces
 *       ni se reemite el aviso: el primero salió por el outbox con la devolución.
 * </ul>
 *
 * <p>Lo llama el listener a través del {@code IdempotentHandler}: la marca de
 * {@code processed_message}, la lápida, la devolución y el evento comitean juntos o no comitea
 * ninguno (invariantes 1 y 2).
 *
 * <p>Empieza tomando el cerrojo de la orden, el mismo que el cobro ({@link OrderLock}). Si un cobro
 * de esta orden está en curso, se espera a que comitee y se devuelve. Si el cobro llega mientras se
 * deja la lápida, espera él y no llama al gateway.
 *
 * <p><b>Límite honesto:</b> la devolución, como el cobro, llama al gateway dentro de la transacción.
 * Con el simulador es exacto; contra un proveedor real la clave de idempotencia sería el
 * {@code paymentId} ({@link RefundRequest}).
 */
@Service
public class RefundOnTimeoutService {

    private static final Logger log = LoggerFactory.getLogger(RefundOnTimeoutService.class);

    private final OrderLock orderLock;
    private final TimedOutOrderRepository timedOutOrders;
    private final PaymentRepository payments;
    private final RefundRepository refunds;
    private final PaymentGateway gateway;
    private final OutboxAppender outbox;

    public RefundOnTimeoutService(
            OrderLock orderLock,
            TimedOutOrderRepository timedOutOrders,
            PaymentRepository payments,
            RefundRepository refunds,
            PaymentGateway gateway,
            OutboxAppender outbox) {
        this.orderLock = orderLock;
        this.timedOutOrders = timedOutOrders;
        this.payments = payments;
        this.refunds = refunds;
        this.gateway = gateway;
        this.outbox = outbox;
    }

    @Transactional
    public void onTimeout(EventEnvelope<OrderTimedOutV1> incoming) {
        UUID orderId = incoming.data().orderId();
        orderLock.lock(orderId);
        timedOutOrders.record(orderId, incoming.data().timedOutAt());

        Optional<Payment> cobro = payments.findByOrderId(orderId);
        if (cobro.isEmpty()) {
            log.info("La orden {} venció antes de cobrarse; queda una lápida para no cobrarla después", orderId);
            return;
        }
        Payment payment = cobro.get();
        if (payment.status() != PaymentStatus.SUCCEEDED) {
            log.info("La orden {} venció con el cobro {}: no hay nada que devolver", orderId, payment.status());
            return;
        }
        if (refunds.existsForPayment(payment.id())) {
            log.info("El cobro {} de la orden {} ya estaba devuelto; no se devuelve dos veces", payment.id(), orderId);
            return;
        }

        RefundRequest peticion = new RefundRequest(payment.id(), orderId, payment.amount(), payment.currency());
        switch (gateway.refund(peticion)) {
            case RefundOutcome.Refunded devuelto -> {
                Refund refund = Refund.of(payment, devuelto.refundCode(), OrderTimedOutV1.REASON);
                refunds.save(refund);
                append(
                        incoming,
                        orderId,
                        new PaymentRefundedV1(orderId, payment.id(), refund.id(), refund.amount(), refund.reason()));
                log.info("Cobro {} de la orden {} devuelto por {}", payment.id(), orderId, refund.reason());
            }
            // Igual que al cobrar: no se intentó, así que no hay desenlace. Se reintenta (ADR-014)
            case RefundOutcome.NotAttempted noIntentado -> throw GatewayUnavailableException.refundCircuitOpen(orderId);
        }
    }

    /**
     * Encadena el aviso con el vencimiento: la correlación es la de la saga y la causación, el id
     * del {@code order.timed_out.v1} que pidió la devolución.
     */
    private void append(EventEnvelope<OrderTimedOutV1> incoming, UUID orderId, PaymentRefundedV1 data) {
        EventEnvelope<PaymentRefundedV1> envelope = EventEnvelope.of(
                ChargePaymentService.SOURCE,
                "order/" + orderId,
                data,
                incoming.correlationId(),
                incoming.id(),
                incoming.traceparent());
        outbox.append(envelope, ChargePaymentService.AGGREGATE_TYPE, orderId.toString());
    }
}
