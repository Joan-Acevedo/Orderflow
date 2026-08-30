package com.orderflow.order.infrastructure.persistence;

import java.util.Optional;
import java.util.UUID;

import jakarta.persistence.LockModeType;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface OrderJpaRepository extends JpaRepository<OrderEntity, UUID> {

    /**
     * {@code SELECT … FOR UPDATE} sobre una sola fila. Serializa a los consumidores de la saga
     * que toquen la misma orden; al ser una fila y no un conjunto, no hay orden de cerrojos que
     * acordar y por tanto no hay deadlock posible.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select o from OrderEntity o where o.id = :id")
    Optional<OrderEntity> lockById(@Param("id") UUID id);
}
