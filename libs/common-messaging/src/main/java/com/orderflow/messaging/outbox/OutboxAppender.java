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
 */
public class OutboxAppender {

    private final JdbcTemplate jdbc;

    public OutboxAppender(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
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
     * message_id (= id CloudEvents, la clave de deduplicación) y el contexto de traza.
     */
    private static Map<String, String> amqpHeadersOf(EventEnvelope<?> envelope) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("message_id", envelope.id());
        headers.put("correlationid", envelope.correlationId());
        if (envelope.traceparent() != null) {
            headers.put("traceparent", envelope.traceparent());
        }
        return headers;
    }
}
