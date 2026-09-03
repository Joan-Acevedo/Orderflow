package com.orderflow.messaging.listener;

import java.io.IOException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;

import com.rabbitmq.client.Channel;

/**
 * El ack manual de todos los listeners de OrderFlow, en un solo sitio (invariante 3).
 *
 * <p>La secuencia importa y es siempre la misma: primero el efecto de negocio con su
 * transacción, y <b>solo si comitea</b> el {@code basicAck}. Al revés —ack y luego trabajar—
 * un proceso que muere en medio pierde el mensaje sin dejar rastro, que es exactamente el
 * fallo que este repo se propone hacer imposible.
 *
 * <p>El fallo hace {@code basicNack} con {@code requeue=false}: el mensaje sale al DLX
 * declarado en los argumentos de la cola. Devolverlo a la cola con una excepción persistente es
 * el bucle infinito clásico de RabbitMQ, y por eso ese {@code false} no es configurable aquí.
 *
 * <p>Existe porque los tres consumidores escribían el mismo bloque try/catch. Uno copiado tres
 * veces es una convención; uno solo, con su test, es un mecanismo.
 */
public class ManualAckDispatcher {

    private static final Logger log = LoggerFactory.getLogger(ManualAckDispatcher.class);

    /** Lo que hace el consumidor con el mensaje. Puede lanzar: de eso se encarga el dispatcher. */
    @FunctionalInterface
    public interface MessageHandler {
        void handle(Message message);
    }

    /**
     * Ejecuta el manejador y confirma o rechaza según el resultado.
     *
     * @throws IOException si el propio ack/nack falla contra el broker; en ese caso el mensaje
     *     queda sin confirmar y RabbitMQ lo reentregará al cerrarse el canal — lo absorbe la
     *     idempotencia del consumidor.
     */
    public void dispatch(String consumerName, Message message, Channel channel, MessageHandler handler)
            throws IOException {
        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        String messageId = message.getMessageProperties().getMessageId();
        String type = message.getMessageProperties().getType();
        try {
            handler.handle(message);
            channel.basicAck(deliveryTag, false);
        } catch (RuntimeException e) {
            // La clasificación transitorio/permanente y los escalones de retry llegan en las
            // tareas 3.1 y 3.2. Hasta entonces cualquier fallo va a la DLQ, donde es visible.
            log.error(
                    "consumer={} falló procesando type={} message_id={}; va a la DLQ",
                    consumerName,
                    type,
                    messageId,
                    e);
            channel.basicNack(deliveryTag, false, false);
        }
    }
}
