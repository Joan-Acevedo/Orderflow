package com.orderflow.inventory.application;

import java.util.UUID;

import com.orderflow.inventory.domain.StockReservation;

/** Puerto de persistencia de las reservas. */
public interface StockReservationRepository {

    boolean existsForOrder(UUID orderId);

    void save(StockReservation reservation);
}
