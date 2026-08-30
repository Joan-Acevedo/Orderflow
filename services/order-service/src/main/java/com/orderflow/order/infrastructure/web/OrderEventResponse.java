package com.orderflow.order.infrastructure.web;

import java.io.UncheckedIOException;
import java.time.Instant;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.JsonNode;
import com.orderflow.events.EventJson;
import com.orderflow.order.application.OrderTimelineEntry;

/**
 * Una línea del timeline (RF-12). {@code toStatus} es null cuando el evento se ignoró por venir
 * fuera de orden: {@code outcome} dice cuál de los dos casos es.
 */
public record OrderEventResponse(
        String eventType, String fromStatus, String toStatus, String outcome, Instant occurredAt, JsonNode event) {

    public static OrderEventResponse from(OrderTimelineEntry entry) {
        return new OrderEventResponse(
                entry.eventType(),
                entry.fromStatus() != null ? entry.fromStatus().name() : null,
                entry.toStatus() != null ? entry.toStatus().name() : null,
                entry.outcome().name(),
                entry.occurredAt(),
                // el sobre se devuelve como JSON anidado, no como cadena escapada: quien
                // consulte el timeline quiere leer el evento, no des-escaparlo
                comoJson(entry.payloadJson()));
    }

    private static JsonNode comoJson(String payloadJson) {
        if (payloadJson == null) {
            return null;
        }
        try {
            return EventJson.mapper().readTree(payloadJson);
        } catch (JacksonException e) {
            throw new UncheckedIOException("payload de order_event_log ilegible", e);
        }
    }
}
