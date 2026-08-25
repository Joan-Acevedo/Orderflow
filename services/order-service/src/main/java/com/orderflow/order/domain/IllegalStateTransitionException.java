package com.orderflow.order.domain;

/**
 * Transición de estado no permitida por la máquina de estados. En un consumidor de eventos
 * NO es un error: significa evento fuera de orden y se registra como IGNORED_OUT_OF_ORDER.
 */
public class IllegalStateTransitionException extends RuntimeException {

    public IllegalStateTransitionException(OrderStatus from, OrderStatus to) {
        super("Transición ilegal: " + from + " → " + to);
    }
}
