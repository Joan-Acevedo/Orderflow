package com.orderflow.events;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** La saga terminó bien: inventario reservado y pago aceptado. Estado terminal. */
public record OrderConfirmedV1(UUID orderId, Instant confirmedAt) implements EventData {

    public static final String TYPE = "order.confirmed.v1";

    public OrderConfirmedV1 {
        Objects.requireNonNull(orderId, "orderId");
        Objects.requireNonNull(confirmedAt, "confirmedAt");
    }

    @Override
    public String eventType() {
        return TYPE;
    }
}
