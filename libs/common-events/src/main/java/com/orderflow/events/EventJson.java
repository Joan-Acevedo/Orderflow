package com.orderflow.events;

import java.io.UncheckedIOException;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

/**
 * Serialización JSON canónica de los eventos. Todos los módulos usan ESTE mapper para eventos:
 * un solo criterio de fechas, nulls y campos desconocidos en todo el sistema.
 */
public final class EventJson {

    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .addModule(new JavaTimeModule())
            // Fechas ISO-8601 ("2026-08-21T14:08:00Z"), nunca epoch numérico.
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            // Compatibilidad hacia delante (ADR-008): añadir un campo opcional al evento
            // no puede romper a los consumidores que aún no lo conocen.
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private EventJson() {}

    public static ObjectMapper mapper() {
        return MAPPER;
    }

    public static String toJson(Object value) {
        try {
            return MAPPER.writeValueAsString(value);
        } catch (JacksonException e) {
            throw new UncheckedIOException("Evento no serializable", e);
        }
    }

    /** Lee un sobre completo con el payload tipado: {@code readEnvelope(json, OrderCreatedV1.class)}. */
    public static <T extends EventData> EventEnvelope<T> readEnvelope(String json, Class<T> dataType) {
        JavaType type = MAPPER.getTypeFactory().constructParametricType(EventEnvelope.class, dataType);
        EventEnvelope<T> sobre;
        try {
            sobre = MAPPER.readValue(json, type);
        } catch (JacksonException e) {
            throw new UncheckedIOException("JSON de evento inválido", e);
        }
        if (sobre == null) {
            // El literal `null` es JSON válido y Jackson lo devuelve tal cual. Rechazarlo aquí
            // evita que el fallo aparezca lejos, como un NullPointerException sin contexto.
            throw new IllegalArgumentException("El cuerpo del evento es null");
        }
        return sobre;
    }
}
