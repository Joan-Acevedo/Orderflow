package com.orderflow.order.application;

import java.util.Optional;
import java.util.UUID;

import com.orderflow.order.domain.Order;

/** Puerto de persistencia del agregado. Lo implementa la infraestructura JPA. */
public interface OrderRepository {

    Order save(Order order);

    Optional<Order> findById(UUID id);
}
