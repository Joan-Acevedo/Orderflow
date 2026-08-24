package com.orderflow.order.domain;

import java.util.Map;
import java.util.Set;

/**
 * Máquina de estados de la orden (docs/PLAN.md §4.4). Las transiciones se validan AQUÍ,
 * en el dominio, no en los listeners: un evento fuera de orden se detecta como
 * {@link IllegalStateTransitionException} y el consumidor decide ignorarlo.
 */
public enum OrderStatus {
    PENDING,
    INVENTORY_RESERVED,
    COMPENSATING,
    CONFIRMED,
    CANCELLED;

    private static final Map<OrderStatus, Set<OrderStatus>> ALLOWED = Map.of(
            PENDING, Set.of(INVENTORY_RESERVED, CANCELLED),
            INVENTORY_RESERVED, Set.of(CONFIRMED, COMPENSATING),
            COMPENSATING, Set.of(CANCELLED),
            CONFIRMED, Set.of(),
            CANCELLED, Set.of());

    public boolean canTransitionTo(OrderStatus target) {
        return ALLOWED.get(this).contains(target);
    }

    public boolean isTerminal() {
        return ALLOWED.get(this).isEmpty();
    }
}
