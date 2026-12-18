package com.orderflow.order.domain;

/**
 * Transición de estado no permitida por la máquina de estados. Un evento fuera de orden no llega
 * hasta aquí: la saga lo clasifica antes con {@link SagaTransition#arrivalAt} y lo reintenta o lo
 * ignora (ADR-011). Si salta, alguien intentó una transición que el modelo no contempla.
 */
public class IllegalStateTransitionException extends RuntimeException {

    public IllegalStateTransitionException(OrderStatus from, OrderStatus to) {
        super("Transición ilegal: " + from + " → " + to);
    }
}
