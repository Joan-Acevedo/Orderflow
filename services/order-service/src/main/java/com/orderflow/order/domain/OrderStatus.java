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

    /**
     * Las dos esperas que vigila el timeout de saga (RF-11, ADR-016) y a dónde lleva vencer cada
     * una. {@code PENDING} no ha apartado nada y se cancela directamente. {@code
     * INVENTORY_RESERVED} tiene stock apartado y pasa por {@code COMPENSATING} hasta que vuelve,
     * como un pago fallido. {@code COMPENSATING} no está: ahí se espera a inventario, y el outbox
     * garantiza que la petición de liberar le llega.
     */
    private static final Map<OrderStatus, OrderStatus> ON_SAGA_TIMEOUT =
            Map.of(PENDING, CANCELLED, INVENTORY_RESERVED, COMPENSATING);

    public boolean canTransitionTo(OrderStatus target) {
        return ALLOWED.get(this).contains(target);
    }

    /** Si el timeout de saga vigila este estado. */
    public boolean isWatchedBySagaTimeout() {
        return ON_SAGA_TIMEOUT.containsKey(this);
    }

    /**
     * El estado al que pasa la orden si la saga vence aquí.
     *
     * @throws IllegalStateException si el timeout no vigila este estado
     */
    public OrderStatus onSagaTimeout() {
        OrderStatus destino = ON_SAGA_TIMEOUT.get(this);
        if (destino == null) {
            throw new IllegalStateException("El timeout de saga no vigila " + this);
        }
        return destino;
    }

    /** Los estados que vigila el timeout de saga: los que busca el barrido. */
    public static Set<OrderStatus> watchedBySagaTimeout() {
        return ON_SAGA_TIMEOUT.keySet();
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
