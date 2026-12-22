package com.orderflow.messaging.outbox;

import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.ChannelProxy;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import com.fasterxml.jackson.core.type.TypeReference;
import com.orderflow.events.EventJson;
import com.rabbitmq.client.Channel;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;

/**
 * Drena outbox_event hacia el exchange de negocio (docs/PLAN.md §5.1).
 *
 * <p>{@code FOR UPDATE SKIP LOCKED} permite N instancias sin duplicar trabajo (RF-03): cada
 * una bloquea su lote y las filas bloqueadas se saltan. La fila solo se marca publicada tras
 * el publisher confirm; si el confirm no llega, queda pendiente y se reintenta → puede haber
 * duplicados. Eso es at-least-once deliberado: los absorbe la idempotencia del consumidor.
 *
 * <p>Cada fila se publica dentro de un span propio, hijo del contexto que se guardó con ella
 * (ADR-020). Cubre el envío y el confirm, y el span de envío de Spring AMQP cuelga de él: la
 * traza del POST sigue a través del outbox.
 */
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private static final String SELECT_BATCH = """
            SELECT id, event_type, payload::text AS payload, headers::text AS headers, attempts
              FROM outbox_event
             WHERE published_at IS NULL AND next_attempt_at <= now()
             ORDER BY created_at
             LIMIT ?
               FOR UPDATE SKIP LOCKED
            """;

    private static final TypeReference<Map<String, String>> HEADERS_TYPE = new TypeReference<>() {};

    private record PendingEvent(UUID id, String eventType, String payload, Map<String, String> headers, int attempts) {}

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final RabbitTemplate rabbit;
    private final OutboxProperties properties;
    private final OutboxTracing tracing;

    public OutboxPublisher(
            JdbcTemplate jdbc,
            TransactionTemplate tx,
            RabbitTemplate rabbit,
            OutboxProperties properties,
            OutboxTracing tracing) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.rabbit = rabbit;
        this.properties = properties;
        this.tracing = tracing;
    }

    /**
     * Publica un lote de pendientes. Devuelve cuántos se confirmaron. Secuencia por fila:
     * enviar con publisher confirms → confirm OK → marcar published_at; cualquier fallo →
     * attempts+1 y backoff exponencial en next_attempt_at.
     */
    public int publishPendingBatch() {
        Integer published = tx.execute(status -> {
            List<PendingEvent> batch = jdbc.query(
                    SELECT_BATCH,
                    (rs, i) -> new PendingEvent(
                            rs.getObject("id", UUID.class),
                            rs.getString("event_type"),
                            rs.getString("payload"),
                            parseHeaders(rs.getString("headers")),
                            rs.getInt("attempts")),
                    properties.batchSize());
            int ok = 0;
            for (PendingEvent event : batch) {
                if (publishConfirmed(event)) {
                    jdbc.update("UPDATE outbox_event SET published_at = now() WHERE id = ?", event.id());
                    ok++;
                } else {
                    // Si el broker no confirmó este, no confirmará los siguientes del lote.
                    // Cortar acota la transacción (peor caso sin corte: batchSize × confirmTimeout
                    // reteniendo una conexión); el resto queda pendiente para el próximo tick.
                    break;
                }
            }
            return ok;
        });
        return published != null ? published : 0;
    }

    @SuppressWarnings("try") // el scope no se lee: abrirlo y cerrarlo es lo que activa el span
    private boolean publishConfirmed(PendingEvent event) {
        Span span = tracing.startPublishSpan(event.id(), event.eventType(), event.attempts() + 1, event.headers());
        // Activo durante el envío: Spring AMQP cuelga de él su span de envío. Y el WARN de un fallo
        // sale en el log con el traceId de la orden.
        try (Tracer.SpanInScope activo = tracing.activate(span)) {
            try {
                if (sendAndWaitForConfirm(event)) {
                    return true;
                }
                String error = "publisher confirm no recibido en " + properties.confirmTimeout();
                span.error(new IllegalStateException(error));
                markFailure(event, error);
            } catch (RuntimeException e) {
                span.error(e);
                markFailure(event, e.toString());
            }
            return false;
        } finally {
            span.end();
        }
    }

    private boolean sendAndWaitForConfirm(PendingEvent event) {
        Boolean confirmed = rabbit.invoke(ops -> {
            // El confirm se espera en el canal REAL por el que sale el mensaje. El que da
            // Spring es un proxy: si el canal se cierra tras el envío (exchange inexistente,
            // conexión caída), abre otro sin avisar, y un canal nuevo sin nada pendiente
            // responde "todo confirmado". El evento se marcaría publicado y se perdería.
            Channel canal = ops.execute(proxy -> ((ChannelProxy) proxy).getTargetChannel());
            // el type CloudEvents ES la routing key
            ops.send(properties.exchange(), event.eventType(), toMessage(event));
            return ops.execute(
                    proxy -> canal.waitForConfirms(properties.confirmTimeout().toMillis()));
        });
        return Boolean.TRUE.equals(confirmed);
    }

    private Message toMessage(PendingEvent event) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setContentEncoding(StandardCharsets.UTF_8.name());
        props.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        // message_id = id CloudEvents: la clave con la que el consumidor deduplica
        props.setMessageId(event.headers().get("message_id"));
        props.setType(event.eventType());
        event.headers().forEach((k, v) -> {
            // El contexto guardado ya es el padre del span de publicación. El traceparent del
            // mensaje lo escribe Spring AMQP con el del span de envío (ADR-019, ADR-020).
            if (!"message_id".equals(k) && !tracing.isPropagationField(k)) {
                props.setHeader(k, v);
            }
        });
        return new Message(event.payload().getBytes(StandardCharsets.UTF_8), props);
    }

    private void markFailure(PendingEvent event, String error) {
        long backoffSeconds = backoffSeconds(event.attempts() + 1, properties.maxBackoff());
        jdbc.update(
                "UPDATE outbox_event SET attempts = attempts + 1, "
                        + "next_attempt_at = now() + make_interval(secs => ?), last_error = ? WHERE id = ?",
                backoffSeconds,
                truncate(error),
                event.id());
        log.warn(
                "outbox: fallo publicando {} ({}), intento {}, próximo en {}s: {}",
                event.id(),
                event.eventType(),
                event.attempts() + 1,
                backoffSeconds,
                error);
    }

    /** Backoff exponencial 2^attempts segundos, acotado. Visible para test unitario. */
    static long backoffSeconds(int attempts, Duration max) {
        long exp = 1L << Math.min(attempts, 30);
        return Math.min(exp, max.toSeconds());
    }

    private static Map<String, String> parseHeaders(String json) {
        try {
            return EventJson.mapper().readValue(json, HEADERS_TYPE);
        } catch (java.io.IOException e) {
            throw new UncheckedIOException("headers de outbox ilegibles", e);
        }
    }

    private static String truncate(String error) {
        return error.length() <= 2000 ? error : error.substring(0, 2000);
    }
}
