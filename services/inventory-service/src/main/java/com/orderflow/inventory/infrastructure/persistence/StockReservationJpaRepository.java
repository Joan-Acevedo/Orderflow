package com.orderflow.inventory.infrastructure.persistence;

import java.util.Optional;
import java.util.UUID;

import jakarta.persistence.LockModeType;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface StockReservationJpaRepository extends JpaRepository<StockReservationEntity, UUID> {

    boolean existsByOrderId(UUID orderId);

    /** {@code SELECT … FOR UPDATE} sobre la única reserva de la orden ({@code UNIQUE (order_id)}). */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select r from StockReservationEntity r where r.orderId = :orderId")
    Optional<StockReservationEntity> lockByOrderId(@Param("orderId") UUID orderId);
}
