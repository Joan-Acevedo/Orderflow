package com.orderflow.events;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * La saga de la orden venció: lleva más del umbral parada en {@code PENDING} o en
 * {@code INVENTORY_RESERVED} (RF-11, ADR-016). Pide a inventario que devuelva lo que apartó para
 * ella, o que no aparte nada si su reserva todavía no ha llegado. A payment le pide lo mismo con el
 * cobro: que lo devuelva, o que no cobre si todavía no lo ha hecho (ADR-017).
 *
 * <p>No es un estado terminal: desde {@code PENDING} la orden ya está cancelada, pero desde
 * {@code INVENTORY_RESERVED} queda en {@code COMPENSATING} hasta que vuelve el stock.
 */
public record OrderTimedOutV1(UUID orderId, Instant timedOutAt) implements EventData {

    public static final String TYPE = "order.timed_out.v1";

    /**
     * El motivo con el que se compensa un timeout. Inventario lo pone en {@code
     * inventory.released.v1} y la orden lo copia a {@code order.cancelled.v1}, igual que hace con
     * el motivo de un pago rechazado (ADR-015). Payment lo pone en {@code payment.refunded.v1}.
     */
    public static final String REASON = "SAGA_TIMEOUT";

    public OrderTimedOutV1 {
        Objects.requireNonNull(orderId, "orderId");
        Objects.requireNonNull(timedOutAt, "timedOutAt");
    }

    @Override
    public String eventType() {
        return TYPE;
    }
}
