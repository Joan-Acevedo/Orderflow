package com.orderflow.events;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** El stock de todas las líneas de la orden quedó reservado. */
public record InventoryReservedV1(UUID orderId, UUID reservationId, List<Line> lines) implements EventData {

    public static final String TYPE = "inventory.reserved.v1";

    public InventoryReservedV1 {
        Objects.requireNonNull(orderId, "orderId");
        Objects.requireNonNull(reservationId, "reservationId");
        lines = List.copyOf(lines);
        if (lines.isEmpty()) {
            throw new IllegalArgumentException("Una reserva tiene al menos una línea");
        }
    }

    public record Line(String sku, int qty) {
        public Line {
            Objects.requireNonNull(sku, "sku");
            if (qty <= 0) {
                throw new IllegalArgumentException("qty debe ser positivo: " + qty);
            }
        }
    }

    @Override
    public String eventType() {
        return TYPE;
    }
}
