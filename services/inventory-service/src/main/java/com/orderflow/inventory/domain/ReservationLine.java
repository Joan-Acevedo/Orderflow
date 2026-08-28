package com.orderflow.inventory.domain;

import java.util.Objects;

/** Cantidad de un SKU dentro de una reserva. */
public record ReservationLine(String sku, int qty) {

    public ReservationLine {
        Objects.requireNonNull(sku, "sku");
        if (sku.isBlank()) {
            throw new IllegalArgumentException("sku vacío");
        }
        if (qty <= 0) {
            throw new IllegalArgumentException("qty debe ser positivo: " + qty);
        }
    }
}
