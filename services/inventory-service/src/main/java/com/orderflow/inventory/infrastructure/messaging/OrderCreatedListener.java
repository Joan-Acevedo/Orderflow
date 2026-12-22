package com.orderflow.inventory.infrastructure.messaging;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.events.OrderTimedOutV1;
import com.orderflow.events.PaymentFailedV1;
import com.orderflow.inventory.application.ReleaseStockService;
import com.orderflow.inventory.application.ReserveStockService;
import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.orderflow.messaging.listener.PermanentProcessingException;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.rabbitmq.client.Channel;

/**
 * Consume {@code q.inventory.order-created}, que trae tres tipos de evento: {@code order.created.v1}
 * reserva el stock (RF-04), y {@code payment.failed.v1} y {@code order.timed_out.v1} lo liberan
 * (compensación, RF-09 y RF-11). El ack es
 * manual siempre (invariante 3): el mensaje se confirma cuando la transacción ya comiteó, nunca
 * antes.
 *
 * <p>El nombre de la clase y el de {@link #CONSUMER} siguen al de la cola, no a un evento. Que la
 * liberación entre por la cola de reservas no justifica renombrar una cola durable ni partir en dos
 * las marcas de {@code processed_message} y las métricas de un mismo consumidor.
 *
 * <p>El efecto de negocio pasa por el {@link IdempotentHandler} (invariante 2), que mete la
 * marca de deduplicación en la misma transacción que la reserva o la liberación.
 *
 * <p>El ack y el rechazo los lleva el {@link ManualAckDispatcher}, compartido por los tres
 * consumidores: aquí solo queda decidir qué se hace con el mensaje.
 */
@Component
public class OrderCreatedListener {

    /** Identifica a este consumidor en {@code processed_message} y en las métricas. */
    static final String CONSUMER = "inventory.order-created";

    private final ReserveStockService reserveStock;
    private final ReleaseStockService releaseStock;
    private final IdempotentHandler idempotent;
    private final ManualAckDispatcher dispatcher;

    public OrderCreatedListener(
            ReserveStockService reserveStock,
            ReleaseStockService releaseStock,
            IdempotentHandler idempotent,
            ManualAckDispatcher dispatcher) {
        this.reserveStock = reserveStock;
        this.releaseStock = releaseStock;
        this.idempotent = idempotent;
        this.dispatcher = dispatcher;
        // sus métricas existen a cero desde el arranque, antes del primer mensaje (ADR-021)
        dispatcher.registerConsumer(CONSUMER);
    }

    @RabbitListener(queues = OrderflowTopology.QUEUE_INVENTORY_ORDER_CREATED)
    public void onMessage(Message message, Channel channel) throws IOException {
        dispatcher.dispatch(CONSUMER, message, channel, this::procesar);
    }

    private void procesar(Message message) {
        String messageId = message.getMessageProperties().getMessageId();
        String type = message.getMessageProperties().getType();
        String cuerpo = new String(message.getBody(), StandardCharsets.UTF_8);
        // Se despacha por el `type` del sobre y no por la routing key recibida: un mensaje que
        // vuelve de un escalón de retry trae como routing key el nombre de la cola, y el tipo no
        // cambia.
        switch (type) {
            case OrderCreatedV1.TYPE -> {
                EventEnvelope<OrderCreatedV1> envelope = EventJson.readEnvelope(cuerpo, OrderCreatedV1.class);
                idempotent.handle(CONSUMER, messageId, () -> reserveStock.reserve(envelope));
            }
            case PaymentFailedV1.TYPE -> {
                // La compensación (RF-09): el cobro falló y el stock apartado vuelve al disponible.
                EventEnvelope<PaymentFailedV1> envelope = EventJson.readEnvelope(cuerpo, PaymentFailedV1.class);
                idempotent.handle(CONSUMER, messageId, () -> releaseStock.release(envelope));
            }
            case OrderTimedOutV1.TYPE -> {
                // El timeout de la saga (RF-11): se devuelve lo apartado, o se cierra la orden para
                // que una reserva tardía no aparte nada (ADR-016).
                EventEnvelope<OrderTimedOutV1> envelope = EventJson.readEnvelope(cuerpo, OrderTimedOutV1.class);
                idempotent.handle(CONSUMER, messageId, () -> releaseStock.releaseOnTimeout(envelope));
            }
            // Esta cola enumera sus tipos, sin comodines: cualquier otro es un binding mal puesto, y
            // descartarlo con ack borraría la única prueba. Sin tipo tampoco se sabe qué hacer: el
            // `case null` evita el NullPointerException del switch, que se reintentaría como
            // transitorio.
            case null, default ->
                throw new PermanentProcessingException("Tipo de evento desconocido para " + CONSUMER + ": " + type);
        }
    }
}
