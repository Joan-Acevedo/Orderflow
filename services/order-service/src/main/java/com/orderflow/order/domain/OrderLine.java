package com.orderflow.order.domain;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Objects;

/** Línea de la orden. Dinero siempre en BigDecimal con escala 2 (invariante 10). */
public record OrderLine(String sku, int qty, BigDecimal unitPrice) {

    public OrderLine {
        Objects.requireNonNull(sku, "sku");
        Objects.requireNonNull(unitPrice, "unitPrice");
        if (sku.isBlank()) {
            throw new IllegalArgumentException("sku vacío");
        }
        if (qty <= 0) {
            throw new IllegalArgumentException("qty debe ser positivo: " + qty);
        }
        if (unitPrice.signum() < 0) {
            throw new IllegalArgumentException("unitPrice negativo: " + unitPrice);
        }
        if (unitPrice.scale() > 2) {
            throw new IllegalArgumentException("unitPrice con más de 2 decimales: " + unitPrice);
        }
        unitPrice = unitPrice.setScale(2, RoundingMode.UNNECESSARY);
    }

    public BigDecimal subtotal() {
        return unitPrice.multiply(BigDecimal.valueOf(qty));
    }
}
