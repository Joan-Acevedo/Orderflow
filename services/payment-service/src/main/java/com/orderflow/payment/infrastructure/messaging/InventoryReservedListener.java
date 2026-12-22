package com.orderflow.payment.infrastructure.messaging;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.OrderTimedOutV1;
import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.orderflow.messaging.listener.PermanentProcessingException;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.payment.application.ChargePaymentService;
import com.orderflow.payment.application.RefundOnTimeoutService;
import com.rabbitmq.client.Channel;

/**
 * Consume {@code q.payment.inventory-reserved}, que trae dos tipos de evento:
 * {@code inventory.reserved.v1} cobra la orden (RF-05), y {@code order.timed_out.v1} devuelve el
 * cobro o deja una lápida para no cobrarla después (RF-09 y RF-11, ADR-017). El ack es manual
 * siempre (invariante 3): el mensaje se confirma cuando la transacción ya comiteó, nunca antes.
 *
 * <p>El nombre de la clase y el de {@link #CONSUMER} siguen al de la cola, no a un evento, igual
 * que en inventario (ADR-016): que el vencimiento entre por la cola de reservas no justifica
 * renombrar una cola durable ni partir en dos las marcas y las métricas de un mismo consumidor.
 *
 * <p>El efecto de negocio pasa por el {@link IdempotentHandler} (invariante 2), que mete la
 * marca de deduplicación en la misma transacción que el cobro o la devolución. El ack y el rechazo
 * los lleva el {@link ManualAckDispatcher}, compartido por los tres consumidores.
 */
@Component
public class InventoryReservedListener {

    /** Identifica a este consumidor en {@code processed_message} y en las métricas. */
    static final String CONSUMER = "payment.inventory-reserved";

    private final ChargePaymentService chargePayment;
    private final RefundOnTimeoutService refundOnTimeout;
    private final IdempotentHandler idempotent;
    private final ManualAckDispatcher dispatcher;

    public InventoryReservedListener(
            ChargePaymentService chargePayment,
            RefundOnTimeoutService refundOnTimeout,
            IdempotentHandler idempotent,
            ManualAckDispatcher dispatcher) {
        this.chargePayment = chargePayment;
        this.refundOnTimeout = refundOnTimeout;
        this.idempotent = idempotent;
        this.dispatcher = dispatcher;
        // sus métricas existen a cero desde el arranque, antes del primer mensaje (ADR-021)
        dispatcher.registerConsumer(CONSUMER);
    }

    @RabbitListener(queues = OrderflowTopology.QUEUE_PAYMENT_INVENTORY_RESERVED)
    public void onMessage(Message message, Channel channel) throws IOException {
        dispatcher.dispatch(CONSUMER, message, channel, this::procesar);
    }

    private void procesar(Message message) {
        String messageId = message.getMessageProperties().getMessageId();
        String type = message.getMessageProperties().getType();
        String cuerpo = new String(message.getBody(), StandardCharsets.UTF_8);
        // Se despacha por el `type` del sobre y no por la routing key: un mensaje que vuelve de un
        // escalón de retry trae como routing key el nombre de la cola, y el tipo no cambia.
        switch (type) {
            case InventoryReservedV1.TYPE -> {
                EventEnvelope<InventoryReservedV1> envelope = EventJson.readEnvelope(cuerpo, InventoryReservedV1.class);
                idempotent.handle(CONSUMER, messageId, () -> chargePayment.charge(envelope));
            }
            case OrderTimedOutV1.TYPE -> {
                // La saga venció (RF-11): se devuelve el cobro, o se cierra la orden para que una
                // reserva tardía no se cobre (ADR-017)
                EventEnvelope<OrderTimedOutV1> envelope = EventJson.readEnvelope(cuerpo, OrderTimedOutV1.class);
                idempotent.handle(CONSUMER, messageId, () -> refundOnTimeout.onTimeout(envelope));
            }
            // Esta cola enumera sus tipos, sin comodines: cualquier otro es un binding sin
            // manejador, y descartarlo con ack borraría la única prueba. Sin tipo tampoco se sabe
            // qué hacer: el `case null` evita el NullPointerException del switch, que se
            // reintentaría como transitorio.
            case null, default ->
                throw new PermanentProcessingException("Tipo de evento desconocido para " + CONSUMER + ": " + type);
        }
    }
}
