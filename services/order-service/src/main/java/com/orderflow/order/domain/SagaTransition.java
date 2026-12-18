package com.orderflow.order.domain;

/**
 * Los hechos de otros servicios que mueven la orden (docs/PLAN.md §4.4), cada uno con la única
 * transición que provoca.
 *
 * <p>Se modela la transición entera y no solo su destino porque {@code CANCELLED} tiene dos
 * entradas: desde {@code PENDING} por la reserva fallida y desde {@code COMPENSATING} por la
 * liberación de stock. Mirando solo el destino, una liberación con la orden en {@code PENDING}
 * la cancelaba, y no se podía saber si un evento llegaba antes o después de su momento (ADR-011).
 */
public enum SagaTransition {
    INVENTORY_RESERVED(OrderStatus.PENDING, OrderStatus.INVENTORY_RESERVED),
    INVENTORY_RESERVATION_FAILED(OrderStatus.PENDING, OrderStatus.CANCELLED),
    PAYMENT_SUCCEEDED(OrderStatus.INVENTORY_RESERVED, OrderStatus.CONFIRMED),
    // COMPENSATING, no CANCELLED: la orden no se cierra hasta que el stock vuelva
    PAYMENT_FAILED(OrderStatus.INVENTORY_RESERVED, OrderStatus.COMPENSATING),
    INVENTORY_RELEASED(OrderStatus.COMPENSATING, OrderStatus.CANCELLED);

    /** Cuándo llega un evento respecto al punto en que está la orden. */
    public enum Arrival {
        /** La orden está en el estado de origen: el evento se aplica. */
        ON_TIME,
        /** La orden aún no ha llegado al origen, pero puede llegar: falta un evento anterior. */
        EARLY,
        /** La orden ya pasó por el origen o se fue por otra rama: no se aplicará nunca. */
        LATE
    }

    private final OrderStatus from;
    private final OrderStatus to;

    SagaTransition(OrderStatus from, OrderStatus to) {
        this.from = from;
        this.to = to;
    }

    public OrderStatus from() {
        return from;
    }

    public OrderStatus to() {
        return to;
    }

    /**
     * Clasifica el evento frente al estado actual de la orden. Lo que distingue un adelantado de un
     * tardío es si el origen todavía es alcanzable, y eso lo dice el mismo grafo que valida las
     * transiciones: no hay una segunda tabla que mantener.
     */
    public Arrival arrivalAt(OrderStatus current) {
        if (current == from) {
            return Arrival.ON_TIME;
        }
        return current.precedes(from) ? Arrival.EARLY : Arrival.LATE;
    }
}
