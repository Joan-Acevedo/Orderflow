package com.orderflow.messaging.outbox;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import com.orderflow.events.EventData;
import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;

/**
 * Escribe el evento en outbox_event DENTRO de la transacción de negocio del llamador
 * (invariante 1): la orden y su evento comitean o se revierten juntos. Publicarlo es
 * trabajo del {@link OutboxPublisher}, nunca de quien llama.
 *
 * <p>Con la fila guarda el contexto del span activo, para que la publicación siga en la misma
 * traza aunque ocurra después y en otro hilo (ADR-020).
 */
public class OutboxAppender {

    private final JdbcTemplate jdbc;
    private final OutboxTracing tracing;

    public OutboxAppender(JdbcTemplate jdbc, OutboxTracing tracing) {
        this.jdbc = jdbc;
        this.tracing = tracing;
    }

    public void append(EventEnvelope<? extends EventData> envelope, String aggregateType, String aggregateId) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException(
                    "OutboxAppender.append exige una transacción activa: el evento debe comitear "
                            + "con el efecto de negocio (invariante 1)");
        }
        jdbc.update(
                "INSERT INTO outbox_event (id, aggregate_type, aggregate_id, event_type, payload, headers) "
                        + "VALUES (?, ?, ?, ?, ?::jsonb, ?::jsonb)",
                UUID.randomUUID(),
                aggregateType,
                aggregateId,
                envelope.type(),
                EventJson.toJson(envelope),
                EventJson.toJson(amqpHeadersOf(envelope)));
    }

    /**
     * Lo que el publicador necesita para armar el mensaje AMQP sin re-parsear el payload:
     * message_id (= id CloudEvents, la clave de deduplicación), la correlación y el contexto de
     * traza. El contexto es el del span activo y no el campo {@code traceparent} del sobre, que no
     * se usa para trazar (ADR-020).
     */
    private Map<String, String> amqpHeadersOf(EventEnvelope<?> envelope) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("message_id", envelope.id());
        headers.put("correlationid", envelope.correlationId());
        headers.putAll(tracing.currentContext());
        return headers;
    }
}
