package com.orderflow.messaging.amqp;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilderSupport;
import org.springframework.amqp.core.MessageProperties;

/**
 * Dónde se publicó un mensaje la primera vez (ADR-012). El broker no lo recuerda: tras un escalón
 * de retry el mensaje vuelve por {@code orderflow.retry-return} con la cola como routing key, y
 * republicarlo ahí no es volver al origen. Por eso lo graba el primer reintento y lo leen la DLQ y,
 * en la 3.4, el replay.
 */
public final class OriginHeaders {

    public static final String HEADER_EXCHANGE = "x-original-exchange";
    public static final String HEADER_ROUTING_KEY = "x-original-routing-key";

    private OriginHeaders() {}

    /** El exchange grabado, o si no hay, el exchange por el que llegó esta entrega. */
    public static String exchangeOf(Message message) {
        return grabadoO(message, HEADER_EXCHANGE, message.getMessageProperties().getReceivedExchange());
    }

    /** La routing key grabada, o si no hay, la routing key con que llegó esta entrega. */
    public static String routingKeyOf(Message message) {
        return grabadoO(
                message, HEADER_ROUTING_KEY, message.getMessageProperties().getReceivedRoutingKey());
    }

    /** Escribe el origen en la copia. Si el mensaje ya lo traía, lo conserva. */
    public static MessageBuilderSupport<Message> stamp(MessageBuilderSupport<Message> copia, Message original) {
        return copia.setHeader(HEADER_EXCHANGE, exchangeOf(original))
                .setHeader(HEADER_ROUTING_KEY, routingKeyOf(original));
    }

    private static String grabadoO(Message message, String header, String recibido) {
        MessageProperties props = message.getMessageProperties();
        // toString(): un header que llega del broker puede ser LongString en vez de String
        Object grabado = props.getHeader(header);
        return grabado != null ? grabado.toString() : recibido;
    }
}
