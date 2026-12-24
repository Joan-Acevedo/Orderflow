package com.orderflow.events;

import java.time.Instant;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Sobre CloudEvents 1.0 de OrderFlow (sobre propio, sin SDK — ver docs/PLAN.md §3.1).
 *
 * <ul>
 *   <li>{@code id}: ULID; viaja también como {@code message_id} de AMQP → clave de deduplicación.
 *   <li>{@code type}: la routing key.
 *   <li>{@code correlationid}: id del primer evento de la saga, constante en toda ella.
 *   <li>{@code causationid}: id del evento que provocó este.
 * </ul>
 *
 * <p>La traza no viaja en el sobre: va en el header {@code traceparent} de AMQP (ADR-019), y el
 * outbox guarda el contexto de cada fila en {@code outbox_event.headers} (ADR-020). Un sobre que
 * traiga la extensión {@code traceparent} de CloudEvents se lee igual: se ignora (ADR-008).
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record EventEnvelope<T extends EventData>(
        @JsonProperty("specversion") String specVersion,
        String id,
        String source,
        String type,
        String subject,
        Instant time,
        @JsonProperty("datacontenttype") String dataContentType,
        @JsonProperty("dataschema") String dataSchema,
        @JsonProperty("correlationid") String correlationId,
        @JsonProperty("causationid") String causationId,
        T data) {

    public static final String SPEC_VERSION = "1.0";
    public static final String JSON_CONTENT_TYPE = "application/json";
    private static final String SCHEMA_URI_PREFIX = "orderflow://contracts/";

    public EventEnvelope {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(time, "time");
        Objects.requireNonNull(correlationId, "correlationId");
        Objects.requireNonNull(data, "data");
        if (!SPEC_VERSION.equals(specVersion)) {
            throw new IllegalArgumentException("specversion no soportada: " + specVersion);
        }
        // Cierra la puerta a un sobre cuya routing key contradice su payload (p. ej. un JSON
        // de payment.failed.v1 deserializado contra el tipo equivocado por una cola mal enlazada).
        if (!type.equals(data.eventType())) {
            throw new IllegalArgumentException(
                    "type '" + type + "' no coincide con el payload '" + data.eventType() + "'");
        }
    }

    /**
     * Envuelve un payload generando id (ULID), time y dataschema. Si {@code correlationId} es
     * null, este evento inicia la saga y su propio id pasa a ser la correlación.
     */
    public static <T extends EventData> EventEnvelope<T> of(
            String source, String subject, T data, String correlationId, String causationId) {
        String id = Ulid.generate();
        return new EventEnvelope<>(
                SPEC_VERSION,
                id,
                source,
                data.eventType(),
                subject,
                Instant.now(),
                JSON_CONTENT_TYPE,
                schemaUriOf(data.eventType()),
                correlationId != null ? correlationId : id,
                causationId,
                data);
    }

    /** URI del JSON Schema del evento: {@code orderflow://contracts/<type>.json}. */
    public static String schemaUriOf(String eventType) {
        return SCHEMA_URI_PREFIX + eventType + ".json";
    }
}
