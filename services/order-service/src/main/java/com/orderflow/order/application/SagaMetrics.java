package com.orderflow.order.application;

import com.orderflow.order.domain.Order;

/**
 * Las métricas de negocio de la saga (docs/PLAN.md §8.2, ADR-021). Los casos de uso dicen qué pasó;
 * cómo se mide y cuándo se publica lo decide la infraestructura.
 *
 * <p>Se llama dentro de la transacción que crea o cierra la orden, pero solo cuenta si esa
 * transacción comitea. Una orden revertida no existió, y un contador no se puede deshacer.
 */
public interface SagaMetrics {

    /** Se creó una orden. */
    void orderCreated(Order order);

    /**
     * La orden llegó a un estado terminal ({@code CONFIRMED} o {@code CANCELLED}).
     *
     * @param reason por qué se canceló, tal como sale en {@code order.cancelled.v1}; {@code null} si
     *     se confirmó
     */
    void orderClosed(Order order, String reason);
}
