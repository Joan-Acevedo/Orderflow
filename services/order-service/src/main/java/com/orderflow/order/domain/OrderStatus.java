package com.orderflow.order.domain;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * Máquina de estados de la orden (docs/PLAN.md §4.4). Las transiciones se validan AQUÍ, en el
 * dominio, no en los listeners. Con este mismo grafo {@link SagaTransition} decide si un evento
 * llega a tiempo, antes o después de su momento.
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

    /**
     * Si desde este estado se puede llegar a {@code later} por una o más transiciones. No es
     * reflexiva: un estado no se precede a sí mismo.
     */
    public boolean precedes(OrderStatus later) {
        Set<OrderStatus> vistos = EnumSet.noneOf(OrderStatus.class);
        Deque<OrderStatus> pendientes = new ArrayDeque<>(ALLOWED.get(this));
        while (!pendientes.isEmpty()) {
            OrderStatus siguiente = pendientes.pop();
            if (siguiente == later) {
                return true;
            }
            if (vistos.add(siguiente)) {
                pendientes.addAll(ALLOWED.get(siguiente));
            }
        }
        return false;
    }
}
