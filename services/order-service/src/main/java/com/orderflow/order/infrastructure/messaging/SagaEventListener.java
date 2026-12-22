package com.orderflow.order.infrastructure.messaging;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import com.orderflow.events.EventData;
import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.InventoryReleasedV1;
import com.orderflow.events.InventoryReservationFailedV1;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.PaymentFailedV1;
import com.orderflow.events.PaymentSucceededV1;
import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.orderflow.messaging.listener.PermanentProcessingException;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.order.application.ApplySagaEventService;
import com.orderflow.order.application.SagaEventCommand;
import com.orderflow.order.domain.SagaTransition;
import com.rabbitmq.client.Channel;

/**
 * Consume {@code q.order.saga}, enlazada a {@code inventory.#} y {@code payment.#} (RF-12):
 * {@code order-service} recibe de vuelta todo lo que provocó y así es el único que conoce el
 * estado agregado de la orden.
 *
 * <p>Aquí solo se traduce: qué tipo de evento es, de qué orden habla y qué transición provoca.
 * Si llega a tiempo, antes o después de su momento lo decide el dominio, dentro de
 * {@link ApplySagaEventService}. El ack lo lleva el {@link ManualAckDispatcher} (invariante 3) y
 * el efecto pasa por el {@link IdempotentHandler} (invariante 2).
 */
@Component
public class SagaEventListener {

    private static final Logger log = LoggerFactory.getLogger(SagaEventListener.class);

    /** Identifica a este consumidor en {@code processed_message} y en las métricas. */
    static final String CONSUMER = "order.saga";

    private final ApplySagaEventService applySagaEvent;
    private final IdempotentHandler idempotent;
    private final ManualAckDispatcher dispatcher;

    public SagaEventListener(
            ApplySagaEventService applySagaEvent, IdempotentHandler idempotent, ManualAckDispatcher dispatcher) {
        this.applySagaEvent = applySagaEvent;
        this.idempotent = idempotent;
        this.dispatcher = dispatcher;
        // sus métricas existen a cero desde el arranque, antes del primer mensaje (ADR-021)
        dispatcher.registerConsumer(CONSUMER);
    }

    @RabbitListener(queues = OrderflowTopology.QUEUE_ORDER_SAGA)
    public void onMessage(Message message, Channel channel) throws IOException {
        dispatcher.dispatch(CONSUMER, message, channel, this::procesar);
    }

    private void procesar(Message message) {
        String messageId = message.getMessageProperties().getMessageId();
        String type = message.getMessageProperties().getType();
        String cuerpo = new String(message.getBody(), StandardCharsets.UTF_8);
        Optional<SagaEventCommand> comando = traducir(type, cuerpo);
        if (comando.isEmpty()) {
            // La cola está enlazada con comodines (inventory.# / payment.#): un evento nuevo
            // de esas familias llega aquí sin que nadie toque la topología. Descartarlo con ack
            // es lo correcto mientras no afecte al estado de la orden; mandarlo a la DLQ haría
            // que añadir un evento en otro servicio disparara alertas en este.
            log.info("Tipo {} sin efecto sobre la saga (message_id={}); se descarta", type, messageId);
            return;
        }
        idempotent.handle(CONSUMER, messageId, () -> applySagaEvent.apply(comando.get()));
    }

    /**
     * Traduce el evento a la transición que provoca (docs/PLAN.md §4.4). El {@code switch} sobre el
     * tipo es exhaustivo por diseño: si mañana llega un evento de inventario o de pago que este
     * servicio no conoce, cae en el {@code default} y se descarta explícitamente en vez de
     * romper.
     */
    private static Optional<SagaEventCommand> traducir(String type, String cuerpo) {
        if (type == null) {
            // Un tipo desconocido puede ser un evento nuevo de inventario o de pagos; un mensaje sin
            // tipo está roto, y descartarlo con ack lo escondería.
            throw new PermanentProcessingException("Mensaje sin tipo de evento para " + CONSUMER);
        }
        return switch (type) {
            case InventoryReservedV1.TYPE -> {
                EventEnvelope<InventoryReservedV1> sobre = EventJson.readEnvelope(cuerpo, InventoryReservedV1.class);
                yield Optional.of(
                        comando(sobre, sobre.data().orderId(), SagaTransition.INVENTORY_RESERVED, null, cuerpo));
            }
            case InventoryReservationFailedV1.TYPE -> {
                EventEnvelope<InventoryReservationFailedV1> sobre =
                        EventJson.readEnvelope(cuerpo, InventoryReservationFailedV1.class);
                yield Optional.of(comando(
                        sobre,
                        sobre.data().orderId(),
                        SagaTransition.INVENTORY_RESERVATION_FAILED,
                        sobre.data().reason().name(),
                        cuerpo));
            }
            case PaymentSucceededV1.TYPE -> {
                EventEnvelope<PaymentSucceededV1> sobre = EventJson.readEnvelope(cuerpo, PaymentSucceededV1.class);
                yield Optional.of(
                        comando(sobre, sobre.data().orderId(), SagaTransition.PAYMENT_SUCCEEDED, null, cuerpo));
            }
            case PaymentFailedV1.TYPE -> {
                EventEnvelope<PaymentFailedV1> sobre = EventJson.readEnvelope(cuerpo, PaymentFailedV1.class);
                yield Optional.of(comando(
                        sobre,
                        sobre.data().orderId(),
                        SagaTransition.PAYMENT_FAILED,
                        sobre.data().reason().name(),
                        cuerpo));
            }
            case InventoryReleasedV1.TYPE -> {
                EventEnvelope<InventoryReleasedV1> sobre = EventJson.readEnvelope(cuerpo, InventoryReleasedV1.class);
                yield Optional.of(comando(
                        sobre,
                        sobre.data().orderId(),
                        SagaTransition.INVENTORY_RELEASED,
                        sobre.data().reason(),
                        cuerpo));
            }
            default -> Optional.empty();
        };
    }

    private static <T extends EventData> SagaEventCommand comando(
            EventEnvelope<T> sobre, UUID orderId, SagaTransition transicion, String reason, String cuerpo) {
        return new SagaEventCommand(
                sobre.type(),
                orderId,
                transicion,
                reason,
                sobre.correlationId(),
                sobre.id(),
                sobre.traceparent(),
                cuerpo);
    }
}
