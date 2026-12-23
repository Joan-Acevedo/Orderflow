package com.orderflow.notification.infrastructure.messaging;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import com.orderflow.events.EventJson;
import com.orderflow.events.OrderCancelledV1;
import com.orderflow.events.OrderConfirmedV1;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.orderflow.messaging.listener.PermanentProcessingException;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.notification.application.NotifyOrderService;
import com.orderflow.notification.domain.Notification;
import com.rabbitmq.client.Channel;

/**
 * Consume {@code q.notification.order}, enlazada a {@code order.#} (RF-13): el fan-out que demuestra
 * que añadir un consumidor no toca a ningún productor (docs/PLAN.md §2.2).
 *
 * <p>Aquí solo se traduce el evento al aviso que provoca. El ack lo lleva el
 * {@link ManualAckDispatcher} (invariante 3) y el envío pasa por el {@link IdempotentHandler}
 * (invariante 2), que mete la marca en la misma transacción que la fila del aviso (ADR-022).
 */
@Component
public class OrderEventsListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsListener.class);

    /** Identifica a este consumidor en {@code processed_message} y en las métricas. */
    static final String CONSUMER = "notification.order";

    private final NotifyOrderService notifyOrder;
    private final IdempotentHandler idempotent;
    private final ManualAckDispatcher dispatcher;

    public OrderEventsListener(
            NotifyOrderService notifyOrder, IdempotentHandler idempotent, ManualAckDispatcher dispatcher) {
        this.notifyOrder = notifyOrder;
        this.idempotent = idempotent;
        this.dispatcher = dispatcher;
        // sus métricas existen a cero desde el arranque, antes del primer mensaje (ADR-021)
        dispatcher.registerConsumer(CONSUMER);
    }

    @RabbitListener(queues = OrderflowTopology.QUEUE_NOTIFICATION_ORDER)
    public void onMessage(Message message, Channel channel) throws IOException {
        dispatcher.dispatch(CONSUMER, message, channel, this::procesar);
    }

    private void procesar(Message message) {
        String messageId = message.getMessageProperties().getMessageId();
        String type = message.getMessageProperties().getType();
        Optional<Notification> aviso = traducir(type, new String(message.getBody(), StandardCharsets.UTF_8));
        if (aviso.isEmpty()) {
            // La cola está enlazada con comodín: un order.* nuevo llega aquí sin que nadie toque la
            // topología. Descartarlo con ack es lo correcto mientras no haya que avisar de él; mandarlo
            // a la DLQ haría que añadir un evento en order-service disparara alertas en este.
            log.info("Tipo {} sin aviso al cliente (message_id={}); se descarta", type, messageId);
            return;
        }
        idempotent.handle(CONSUMER, messageId, () -> notifyOrder.notify(aviso.get(), messageId));
    }

    /**
     * El aviso que provoca cada evento. {@code order.timed_out.v1} no tiene: la saga vencida siempre
     * acaba en un {@code order.cancelled.v1}, que es el que avisa (ADR-022).
     */
    private static Optional<Notification> traducir(String type, String cuerpo) {
        if (type == null) {
            // Un tipo desconocido puede ser un evento nuevo de la orden; un mensaje sin tipo está roto,
            // y descartarlo con ack lo escondería.
            throw new PermanentProcessingException("Mensaje sin tipo de evento para " + CONSUMER);
        }
        return switch (type) {
            case OrderCreatedV1.TYPE -> {
                OrderCreatedV1 creada =
                        EventJson.readEnvelope(cuerpo, OrderCreatedV1.class).data();
                yield Optional.of(Notification.received(
                        creada.orderId(),
                        creada.lines().stream()
                                .map(linea -> new Notification.Line(linea.sku(), linea.qty(), linea.unitPrice()))
                                .toList(),
                        creada.totalAmount(),
                        creada.currency()));
            }
            case OrderConfirmedV1.TYPE -> {
                OrderConfirmedV1 confirmada =
                        EventJson.readEnvelope(cuerpo, OrderConfirmedV1.class).data();
                yield Optional.of(Notification.confirmed(confirmada.orderId(), confirmada.confirmedAt()));
            }
            case OrderCancelledV1.TYPE -> {
                OrderCancelledV1 cancelada =
                        EventJson.readEnvelope(cuerpo, OrderCancelledV1.class).data();
                yield Optional.of(
                        Notification.cancelled(cancelada.orderId(), cancelada.reason(), cancelada.cancelledAt()));
            }
            default -> Optional.empty();
        };
    }
}
