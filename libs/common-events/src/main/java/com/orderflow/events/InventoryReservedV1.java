package com.orderflow.events;

import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * El stock de todas las líneas de la orden quedó reservado.
 *
 * <p>{@code amount} y {@code currency} son contexto de saga, no datos de inventario:
 * {@code inventory-service} los copia del {@code order.created.v1} que está procesando para que
 * el paso siguiente —cobrar— pueda actuar con un solo mensaje. El porqué y lo que cuesta, en
 * ADR-009.
 */
public record InventoryReservedV1(
        UUID orderId, UUID reservationId, List<Line> lines, BigDecimal amount, String currency)
        implements EventData {

    public static final String TYPE = "inventory.reserved.v1";

    public InventoryReservedV1 {
        Objects.requireNonNull(orderId, "orderId");
        Objects.requireNonNull(reservationId, "reservationId");
        Objects.requireNonNull(amount, "amount");
        Objects.requireNonNull(currency, "currency");
        lines = List.copyOf(lines);
        if (lines.isEmpty()) {
            throw new IllegalArgumentException("Una reserva tiene al menos una línea");
        }
        if (amount.signum() < 0) {
            throw new IllegalArgumentException("amount negativo: " + amount);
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
