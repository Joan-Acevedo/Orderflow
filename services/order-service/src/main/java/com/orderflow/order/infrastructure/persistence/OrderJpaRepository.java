package com.orderflow.order.infrastructure.persistence;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import jakarta.persistence.LockModeType;

import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.orderflow.order.domain.OrderStatus;

public interface OrderJpaRepository extends JpaRepository<OrderEntity, UUID> {

    /**
     * {@code SELECT … FOR UPDATE} sobre una sola fila. Serializa a los consumidores de la saga
     * que toquen la misma orden; al ser una fila y no un conjunto, no hay orden de cerrojos que
     * acordar y por tanto no hay deadlock posible.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select o from OrderEntity o where o.id = :id")
    Optional<OrderEntity> lockById(@Param("id") UUID id);

    /**
     * Candidatas del timeout de saga. La sirve {@code idx_orders_stuck (status, status_changed_at)},
     * parcial sobre los estados no terminales, que son los únicos que se buscan.
     */
    @Query("select o.id from OrderEntity o where o.status in :estados and o.statusChangedAt < :corte"
            + " order by o.statusChangedAt")
    List<UUID> findStalledIds(
            @Param("estados") Collection<OrderStatus> estados, @Param("corte") Instant corte, Limit limit);
}
