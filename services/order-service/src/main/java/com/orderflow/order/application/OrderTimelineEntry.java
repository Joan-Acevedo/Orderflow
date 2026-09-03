package com.orderflow.order.application;

import java.time.Instant;

import com.orderflow.order.domain.OrderStatus;

/**
 * Una línea del timeline de la orden (RF-12). Modelo de lectura: no es el agregado ni se
 * escribe desde aquí.
 */
public record OrderTimelineEntry(
        String eventType,
        OrderStatus fromStatus,
        OrderStatus toStatus,
        SagaEventOutcome outcome,
        Instant occurredAt,
        String payloadJson) {}
