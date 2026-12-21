package com.orderflow.inventory.application;

import java.util.Optional;
import java.util.UUID;

import com.orderflow.inventory.domain.StockReservation;

/** Puerto de persistencia de las reservas. */
public interface StockReservationRepository {

    boolean existsForOrder(UUID orderId);

    void save(StockReservation reservation);

    /**
     * Carga la reserva de la orden bloqueando su fila ({@code SELECT … FOR UPDATE}). Dos
     * liberaciones de la misma orden que lleguen a la vez se ponen en fila: la segunda ve la
     * reserva ya liberada en vez de devolver el stock otra vez (ADR-015).
     */
    Optional<StockReservation> lockByOrderId(UUID orderId);

    /** Persiste el estado de una reserva que esta transacción cargó con {@link #lockByOrderId}. */
    void updateStatus(StockReservation reservation);
}
