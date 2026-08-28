package com.orderflow.inventory.infrastructure.persistence;

import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;

public interface StockReservationJpaRepository extends JpaRepository<StockReservationEntity, UUID> {

    boolean existsByOrderId(UUID orderId);
}
