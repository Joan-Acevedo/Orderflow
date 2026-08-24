package com.orderflow.events;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** La orden quedó cancelada (fallo de reserva, de pago o timeout de saga). Estado terminal. */
public record OrderCancelledV1(UUID orderId, String reason, Instant cancelledAt) implements EventData {

    public static final String TYPE = "order.cancelled.v1";

    public OrderCancelledV1 {
        Objects.requireNonNull(orderId, "orderId");
        Objects.requireNonNull(reason, "reason");
        Objects.requireNonNull(cancelledAt, "cancelledAt");
    }

    @Override
    public String eventType() {
        return TYPE;
    }
}
