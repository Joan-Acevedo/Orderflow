package com.orderflow.messaging.dlq;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;

import com.orderflow.messaging.amqp.ConfirmedPublisher;
import com.orderflow.messaging.amqp.OriginHeaders;
import com.orderflow.messaging.retry.RetryScheduler;
import com.orderflow.messaging.topology.OrderflowTopology;

/**
 * Deja en la DLQ una copia del mensaje que dice por qué falló (RF-08, ADR-012). Un nack no puede
 * añadir headers: con él, la excepción se quedaría en el log de la réplica que lo procesó.
 *
 * <p>Quien llama confirma el original solo si este método dice que la copia está en la DLQ. Si
 * no, lo rechaza y el mensaje llega igual por el DLX declarado en su cola, aunque sin diagnóstico.
 * Entre la copia y el ack cabe una caída, y entonces habrá dos copias del mismo {@code
 * message_id} en la DLQ: un replay de ambas lo absorbe la idempotencia.
 */
public class DeadLetterPublisher {

    public static final String HEADER_REASON = "x-death-reason";
    public static final String HEADER_EXCEPTION_CLASS = "x-exception-class";
    public static final String HEADER_EXCEPTION_MESSAGE = "x-exception-message";
    public static final String HEADER_STACKTRACE = "x-stacktrace";
    public static final String HEADER_FAILED_AT = "x-failed-at";

    /**
     * Tope de la traza y del mensaje de la excepción, en bytes UTF-8. Un header sin límite puede
     * pasarse del {@code frame_max} del broker (128 KB por defecto), y eso cierra la conexión.
     */
    public static final int MAX_HEADER_BYTES = 4096;

    /** Marca el final de un header cortado, para que nadie lo lea como la traza entera. */
    public static final String TRUNCATION_MARK = "... [truncado]";

    /** Lo que esta clase escribe para explicar el fallo. El replay lo quita (ADR-013). */
    public static final List<String> DIAGNOSTIC_HEADERS = List.of(
            HEADER_REASON, HEADER_EXCEPTION_CLASS, HEADER_EXCEPTION_MESSAGE, HEADER_STACKTRACE, HEADER_FAILED_AT);

    /**
     * Los escribe el broker al mover un mensaje. RabbitMQ 4 descarta el {@code x-death} que
     * publica un cliente; copiar el resto dejaría un historial a medias que no cuadra.
     */
    public static final List<String> BROKER_HISTORY_HEADERS = List.of(
            "x-death",
            "x-first-death-queue",
            "x-first-death-reason",
            "x-first-death-exchange",
            "x-last-death-queue",
            "x-last-death-reason",
            "x-last-death-exchange");

    private final ConfirmedPublisher publisher;
    private final Clock clock;

    public DeadLetterPublisher(ConfirmedPublisher publisher, Clock clock) {
        this.publisher = publisher;
        this.clock = clock;
    }

    /**
     * Publica la copia en {@code orderflow.dlx} con la routing key de la DLQ de su cola.
     *
     * @param causa la excepción que lanzó el consumidor, tal cual
     * @return si la copia está en la DLQ. Si no, el original no se puede confirmar.
     */
    public boolean publish(Message message, DeadLetterReason reason, Throwable causa) {
        Throwable raiz = causaRaiz(causa);
        MessageBuilder copia = MessageBuilder.fromClonedMessage(message);
        BROKER_HISTORY_HEADERS.forEach(copia::removeHeader);
        OriginHeaders.stamp(copia, message)
                .setHeader(HEADER_REASON, reason.headerValue())
                .setHeader(HEADER_EXCEPTION_CLASS, raiz.getClass().getName())
                .setHeader(HEADER_EXCEPTION_MESSAGE, truncar(Objects.toString(raiz.getMessage(), "")))
                .setHeader(HEADER_STACKTRACE, truncar(trazaDe(causa)))
                .setHeader(HEADER_FAILED_AT, clock.instant().toString())
                .setHeader(RetryScheduler.HEADER_RETRY_COUNT, RetryScheduler.retryCountOf(message))
                // Spring lo vacía al recibir; sin volver a ponerlo, reiniciar el broker vaciaría la DLQ
                .setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        Message aPublicar = copia.build();
        // Spring AMQP 3.2 lo deriva del x-death al recibir y lo publicaría como header retry-count,
        // contradiciendo a x-retry-count: es historial del broker con otro nombre
        aPublicar.getMessageProperties().setRetryCount(0);
        String dlq = OrderflowTopology.deadLetterQueueOf(
                message.getMessageProperties().getConsumerQueue());
        return publisher.publish(OrderflowTopology.EXCHANGE_DLX, dlq, aPublicar);
    }

    /**
     * La última causa de la cadena: la que explica (Jackson, Postgres…), no la que la envuelve. Una
     * cadena puede tener ciclos; sin el registro de vistas, esto colgaría al consumidor.
     */
    private static Throwable causaRaiz(Throwable error) {
        Set<Throwable> vistas = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable raiz = error;
        for (Throwable causa = error; causa != null && vistas.add(causa); causa = causa.getCause()) {
            raiz = causa;
        }
        return raiz;
    }

    private static String trazaDe(Throwable error) {
        StringWriter traza = new StringWriter();
        error.printStackTrace(new PrintWriter(traza));
        return traza.toString();
    }

    /** Corta a {@link #MAX_HEADER_BYTES} en UTF-8 sin dejar medio carácter al final. */
    static String truncar(String texto) {
        byte[] bytes = texto.getBytes(StandardCharsets.UTF_8);
        if (bytes.length <= MAX_HEADER_BYTES) {
            return texto;
        }
        int fin = MAX_HEADER_BYTES - TRUNCATION_MARK.getBytes(StandardCharsets.UTF_8).length;
        // un byte 10xxxxxx continúa el carácter anterior: cortar ahí lo partiría
        while (fin > 0 && (bytes[fin] & 0xC0) == 0x80) {
            fin--;
        }
        return new String(bytes, 0, fin, StandardCharsets.UTF_8) + TRUNCATION_MARK;
    }
}
