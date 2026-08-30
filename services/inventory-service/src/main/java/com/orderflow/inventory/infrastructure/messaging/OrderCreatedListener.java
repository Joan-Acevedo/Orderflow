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
import com.orderflow.inventory.application.ReserveStockService;
import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.rabbitmq.client.Channel;

/**
 * Consume {@code q.inventory.order-created} (RF-04). El ack es manual siempre (invariante 3):
 * el mensaje se confirma cuando la transacción ya comiteó, nunca antes.
 *
 * <p>El efecto de negocio pasa por el {@link IdempotentHandler} (invariante 2), que mete la
 * marca de deduplicación en la misma transacción que la reserva.
 *
 * <p>Un fallo hace {@code basicNack} con {@code requeue=false}: el mensaje sale hacia el DLX
 * declarado en los argumentos de la cola. Devolverlo a la cola con una excepción persistente
 * es el bucle infinito clásico de RabbitMQ. La clasificación transitorio/permanente y los
 * escalones de retry llegan en el Sprint 3 (tareas 3.1 y 3.2); hasta entonces, cualquier fallo
 * va directo a la DLQ, donde al menos es visible.
 */
@Component
public class OrderCreatedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderCreatedListener.class);

    /** Identifica a este consumidor en {@code processed_message} y en las métricas. */
    static final String CONSUMER = "inventory.order-created";

    private final ReserveStockService reserveStock;
    private final IdempotentHandler idempotent;

    public OrderCreatedListener(ReserveStockService reserveStock, IdempotentHandler idempotent) {
        this.reserveStock = reserveStock;
        this.idempotent = idempotent;
    }

    @RabbitListener(queues = OrderflowTopology.QUEUE_INVENTORY_ORDER_CREATED)
    public void onMessage(Message message, Channel channel) throws IOException {
        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        String messageId = message.getMessageProperties().getMessageId();
        String type = message.getMessageProperties().getType();
        try {
            procesar(type, messageId, message);
            channel.basicAck(deliveryTag, false);
        } catch (RuntimeException e) {
            log.error("Fallo procesando {} (message_id={}); va a la DLQ", type, messageId, e);
            channel.basicNack(deliveryTag, false, false);
        }
    }

    private void procesar(String type, String messageId, Message message) {
        // Se despacha por el `type` del sobre y no por la routing key recibida: cuando el
        // Sprint 3 haga pasar el mensaje por los escalones de retry la routing key cambiará,
        // pero el tipo del evento seguirá siendo el mismo.
        if (!OrderCreatedV1.TYPE.equals(type)) {
            // La cola también está enlazada a payment.failed.v1, que dispara la liberación de
            // stock en la tarea 3.6. Hasta entonces se descarta con ack: reintentarlo o
            // mandarlo a la DLQ solo ensuciaría la señal de un evento que aún nadie maneja.
            log.info("Tipo {} sin manejador todavía (message_id={}); se descarta", type, messageId);
            return;
        }
        String cuerpo = new String(message.getBody(), StandardCharsets.UTF_8);
        EventEnvelope<OrderCreatedV1> envelope = EventJson.readEnvelope(cuerpo, OrderCreatedV1.class);
        idempotent.handle(CONSUMER, messageId, () -> reserveStock.reserve(envelope));
    }
}
