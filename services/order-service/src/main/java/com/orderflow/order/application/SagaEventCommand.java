package com.orderflow.order.application;

import java.util.UUID;

import com.orderflow.order.domain.SagaTransition;

/**
 * Un evento de la saga ya normalizado: la capa de infraestructura decide qué tipo es y qué
 * transición provoca, y el dominio decide si llega a tiempo para aplicarla.
 *
 * @param eventType el {@code type} del sobre CloudEvents, tal cual, para el timeline
 * @param transition la transición que provoca este evento, con su origen y su destino
 * @param eventId id del sobre entrante; pasa a ser la causación del evento terminal
 * @param reason motivo de cancelación que viaja al evento terminal; null si no aplica
 * @param payloadJson el sobre completo, que se guarda en {@code order_event_log.payload}
 */
public record SagaEventCommand(
        String eventType,
        UUID orderId,
        SagaTransition transition,
        String reason,
        String correlationId,
        String eventId,
        String traceparent,
        String payloadJson) {}
