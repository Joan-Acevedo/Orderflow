package com.orderflow.inventory.domain;

import java.util.Objects;

/**
 * Línea que impidió la reserva. Viaja en el evento de fallo: sin el detalle, quien lo consume
 * sabe que la orden se cancela pero no por cuánto se quedó corta.
 */
public record MissingStock(String sku, int requested, int available) {

    public MissingStock {
        Objects.requireNonNull(sku, "sku");
    }
}
