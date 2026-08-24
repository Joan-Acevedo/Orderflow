package com.orderflow.events;

import java.util.Objects;
import java.util.UUID;

/** La reserva de stock quedó liberada (compensación). Liberar dos veces es un no-op. */
public record InventoryReleasedV1(UUID orderId, UUID reservationId, String reason) implements EventData {

    public static final String TYPE = "inventory.released.v1";

    public InventoryReleasedV1 {
        Objects.requireNonNull(orderId, "orderId");
        Objects.requireNonNull(reservationId, "reservationId");
        Objects.requireNonNull(reason, "reason");
    }

    @Override
    public String eventType() {
        return TYPE;
    }
}
