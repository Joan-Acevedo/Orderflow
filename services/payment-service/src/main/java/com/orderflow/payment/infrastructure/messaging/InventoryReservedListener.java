package com.orderflow.payment.infrastructure.messaging;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.payment.application.ChargePaymentService;
import com.rabbitmq.client.Channel;

/**
 * Consume {@code q.payment.inventory-reserved} (RF-05). El ack es manual siempre
 * (invariante 3): el mensaje se confirma cuando la transacción ya comiteó, nunca antes.
 *
 * <p>El efecto de negocio pasa por el {@link IdempotentHandler} (invariante 2), que mete la
 * marca de deduplicación en la misma transacción que el cobro. El ack y el rechazo los lleva el
 * {@link ManualAckDispatcher}, compartido por los tres consumidores.
 */
@Component
public class InventoryReservedListener {

    private static final Logger log = LoggerFactory.getLogger(InventoryReservedListener.class);

    /** Identifica a este consumidor en {@code processed_message} y en las métricas. */
    static final String CONSUMER = "payment.inventory-reserved";

    private final ChargePaymentService chargePayment;
    private final IdempotentHandler idempotent;
    private final ManualAckDispatcher dispatcher;

    public InventoryReservedListener(
            ChargePaymentService chargePayment, IdempotentHandler idempotent, ManualAckDispatcher dispatcher) {
        this.chargePayment = chargePayment;
        this.idempotent = idempotent;
        this.dispatcher = dispatcher;
    }

    @RabbitListener(queues = OrderflowTopology.QUEUE_PAYMENT_INVENTORY_RESERVED)
    public void onMessage(Message message, Channel channel) throws IOException {
        dispatcher.dispatch(CONSUMER, message, channel, this::procesar);
    }

    private void procesar(Message message) {
        String messageId = message.getMessageProperties().getMessageId();
        String type = message.getMessageProperties().getType();
        // Se despacha por el `type` del sobre y no por la routing key: cuando el Sprint 3 haga
        // pasar el mensaje por los escalones de retry, la routing key cambiará y el tipo no.
        if (!InventoryReservedV1.TYPE.equals(type)) {
            // Esta cola solo está enlazada a inventory.reserved.v1, así que llegar aquí
            // significa que alguien añadió un binding sin manejador. Se registra y se descarta.
            log.warn("Tipo inesperado {} en la cola de cobros (message_id={}); se descarta", type, messageId);
            return;
        }
        String cuerpo = new String(message.getBody(), StandardCharsets.UTF_8);
        EventEnvelope<InventoryReservedV1> envelope = EventJson.readEnvelope(cuerpo, InventoryReservedV1.class);
        idempotent.handle(CONSUMER, messageId, () -> chargePayment.charge(envelope));
    }
}
