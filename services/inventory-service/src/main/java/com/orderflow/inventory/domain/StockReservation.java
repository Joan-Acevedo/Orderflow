package com.orderflow.inventory.domain;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Lo que este servicio apartó para una orden. Hay como mucho una por orden —lo garantiza el
 * {@code UNIQUE (order_id)} de la tabla, segunda línea de defensa contra duplicados—, así que
 * el {@code orderId} identifica la reserva tanto como su propio id.
 */
public final class StockReservation {

    private final UUID id;
    private final UUID orderId;
    private final List<ReservationLine> lines;
    private final Instant createdAt;
    private final ReservationStatus status;
    private final Instant releasedAt;

    private StockReservation(
            UUID id,
            UUID orderId,
            List<ReservationLine> lines,
            ReservationStatus status,
            Instant createdAt,
            Instant releasedAt) {
        this.id = id;
        this.orderId = orderId;
        this.lines = lines;
        this.status = status;
        this.createdAt = createdAt;
        this.releasedAt = releasedAt;
    }

    public static StockReservation create(UUID orderId, List<ReservationLine> lines) {
        Objects.requireNonNull(orderId, "orderId");
        List<ReservationLine> copia = List.copyOf(lines);
        if (copia.isEmpty()) {
            throw new IllegalArgumentException("Una reserva tiene al menos una línea");
        }
        return new StockReservation(UUID.randomUUID(), orderId, copia, ReservationStatus.RESERVED, Instant.now(), null);
    }

    /** Rehidrata desde la persistencia. No valida: la fila ya pasó por {@link #create}. */
    public static StockReservation rehydrate(
            UUID id,
            UUID orderId,
            List<ReservationLine> lines,
            ReservationStatus status,
            Instant createdAt,
            Instant releasedAt) {
        return new StockReservation(id, orderId, List.copyOf(lines), status, createdAt, releasedAt);
    }

    public UUID id() {
        return id;
    }

    public UUID orderId() {
        return orderId;
    }

    public List<ReservationLine> lines() {
        return lines;
    }

    public ReservationStatus status() {
        return status;
    }

    public Instant createdAt() {
        return createdAt;
    }

    public Instant releasedAt() {
        return releasedAt;
    }
}
