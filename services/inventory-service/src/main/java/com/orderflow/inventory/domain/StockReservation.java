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

    /**
     * Una lápida: la reserva de una orden cuya saga venció antes de que inventario reservara nada
     * (ADR-016). Nace {@code RELEASED} y sin líneas, así que no aparta ni devuelve stock. Su papel
     * es ocupar el {@code UNIQUE (order_id)}: si después llega el {@code order.created.v1} de esa
     * orden, encuentra que ya tiene reserva y no aparta stock para una orden cancelada.
     */
    public static StockReservation closedBeforeReserving(UUID orderId) {
        Objects.requireNonNull(orderId, "orderId");
        Instant ahora = Instant.now();
        return new StockReservation(UUID.randomUUID(), orderId, List.of(), ReservationStatus.RELEASED, ahora, ahora);
    }

    /**
     * Rehidrata desde la persistencia. No valida: la fila ya pasó por {@link #create} o por {@link
     * #closedBeforeReserving}.
     */
    public static StockReservation rehydrate(
            UUID id,
            UUID orderId,
            List<ReservationLine> lines,
            ReservationStatus status,
            Instant createdAt,
            Instant releasedAt) {
        return new StockReservation(id, orderId, List.copyOf(lines), status, createdAt, releasedAt);
    }

    /**
     * La misma reserva, liberada ahora. Devuelve otra instancia y deja esta intacta.
     *
     * <p>Liberar dos veces es un error aquí, no un no-op: el no-op de la compensación (ADR-015) lo
     * decide la aplicación mirando {@link #isReleased()} antes de tocar el stock. Si este método lo
     * absorbiera en silencio, el stock ya se habría devuelto dos veces cuando se enterase.
     */
    public StockReservation release() {
        if (isReleased()) {
            throw new IllegalStateException("La reserva %s de la orden %s ya estaba liberada".formatted(id, orderId));
        }
        return new StockReservation(id, orderId, lines, ReservationStatus.RELEASED, createdAt, Instant.now());
    }

    public boolean isReleased() {
        return status == ReservationStatus.RELEASED;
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
