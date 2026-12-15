package com.orderflow.inventory.infrastructure.messaging;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.events.PaymentFailedV1;
import com.orderflow.inventory.application.ReserveStockService;
import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.orderflow.messaging.listener.PermanentProcessingException;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.rabbitmq.client.Channel;

/**
 * Consume {@code q.inventory.order-created} (RF-04). El ack es manual siempre (invariante 3):
 * el mensaje se confirma cuando la transacción ya comiteó, nunca antes.
 *
 * <p>El efecto de negocio pasa por el {@link IdempotentHandler} (invariante 2), que mete la
 * marca de deduplicación en la misma transacción que la reserva.
 *
 * <p>El ack y el rechazo los lleva el {@link ManualAckDispatcher}, compartido por los tres
 * consumidores: aquí solo queda decidir qué se hace con el mensaje.
 */
@Component
public class OrderCreatedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderCreatedListener.class);

    /** Identifica a este consumidor en {@code processed_message} y en las métricas. */
    static final String CONSUMER = "inventory.order-created";

    private final ReserveStockService reserveStock;
    private final IdempotentHandler idempotent;
    private final ManualAckDispatcher dispatcher;

    public OrderCreatedListener(
            ReserveStockService reserveStock, IdempotentHandler idempotent, ManualAckDispatcher dispatcher) {
        this.reserveStock = reserveStock;
        this.idempotent = idempotent;
        this.dispatcher = dispatcher;
    }

    @RabbitListener(queues = OrderflowTopology.QUEUE_INVENTORY_ORDER_CREATED)
    public void onMessage(Message message, Channel channel) throws IOException {
        dispatcher.dispatch(CONSUMER, message, channel, this::procesar);
    }

    private void procesar(Message message) {
        String messageId = message.getMessageProperties().getMessageId();
        String type = message.getMessageProperties().getType();
        // Se despacha por el `type` del sobre y no por la routing key recibida: cuando el
        // Sprint 3 haga pasar el mensaje por los escalones de retry la routing key cambiará,
        // pero el tipo del evento seguirá siendo el mismo.
        if (PaymentFailedV1.TYPE.equals(type)) {
            // La cola también está enlazada a payment.failed.v1, que dispara la liberación de
            // stock en la tarea 3.6. Hasta entonces se descarta con ack: reintentarlo o
            // mandarlo a la DLQ solo ensuciaría la señal de un evento que aún nadie maneja.
            log.info("Tipo {} sin manejador todavía (message_id={}); se descarta", type, messageId);
            return;
        }
        if (!OrderCreatedV1.TYPE.equals(type)) {
            // Esta cola enumera sus tipos, sin comodines: cualquier otro es un binding mal
            // puesto. Descartarlo con ack borraría la única prueba.
            throw new PermanentProcessingException("Tipo de evento desconocido para " + CONSUMER + ": " + type);
        }
        String cuerpo = new String(message.getBody(), StandardCharsets.UTF_8);
        EventEnvelope<OrderCreatedV1> envelope = EventJson.readEnvelope(cuerpo, OrderCreatedV1.class);
        idempotent.handle(CONSUMER, messageId, () -> reserveStock.reserve(envelope));
    }
}
