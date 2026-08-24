package com.orderflow.events;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** No se pudo reservar el stock. La saga compensa: la orden se cancela. */
public record InventoryReservationFailedV1(UUID orderId, Reason reason, List<MissingLine> missing)
        implements EventData {

    public static final String TYPE = "inventory.reservation_failed.v1";

    public InventoryReservationFailedV1 {
        Objects.requireNonNull(orderId, "orderId");
        Objects.requireNonNull(reason, "reason");
        missing = List.copyOf(missing);
    }

    public enum Reason {
        OUT_OF_STOCK,
        UNKNOWN_SKU
    }

    public record MissingLine(String sku, int requested, int available) {
        public MissingLine {
            Objects.requireNonNull(sku, "sku");
        }
    }

    @Override
    public String eventType() {
        return TYPE;
    }
}
