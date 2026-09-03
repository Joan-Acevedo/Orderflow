package com.orderflow.order.application;

import java.util.UUID;

import com.orderflow.order.domain.OrderStatus;

/**
 * Un evento de la saga ya normalizado: la capa de infraestructura decide qué tipo es y a qué
 * estado aspira, y la aplicación solo decide si la orden puede ir ahí.
 *
 * @param eventType el {@code type} del sobre CloudEvents, tal cual, para el timeline
 * @param targetStatus estado al que lleva este evento si la orden lo admite
 * @param eventId id del sobre entrante; pasa a ser la causación del evento terminal
 * @param reason motivo de cancelación que viaja al evento terminal; null si no aplica
 * @param payloadJson el sobre completo, que se guarda en {@code order_event_log.payload}
 */
public record SagaEventCommand(
        String eventType,
        UUID orderId,
        OrderStatus targetStatus,
        String reason,
        String correlationId,
        String eventId,
        String traceparent,
        String payloadJson) {}
