package com.orderflow.payment.application;

import java.util.UUID;

/**
 * Pone en fila todo lo que payment hace con una misma orden: el cobro y el vencimiento (ADR-017).
 *
 * <p>Se toma al empezar la transacción y se suelta al comitear o revertir. El segundo en llegar
 * espera, y cuando entra lee lo que comiteó el primero. Sin esto, un cobro en curso y un
 * vencimiento de la misma orden no se ven: el vencimiento deja la lápida porque no encuentra cobro,
 * y el cobro comitea igualmente.
 */
public interface OrderLock {

    /**
     * @throws IllegalStateException si no hay una transacción activa: fuera de ella el cerrojo se
     *     soltaría al momento y no protegería nada
     */
    void lock(UUID orderId);
}
