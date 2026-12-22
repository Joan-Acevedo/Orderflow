package com.orderflow.payment.application;

import java.time.Instant;
import java.util.UUID;

/**
 * La lápida de payment (ADR-017): las órdenes cuya saga venció. Una orden que está aquí no se cobra,
 * aunque su {@code inventory.reserved.v1} llegue después.
 */
public interface TimedOutOrderRepository {

    /** Deja la lápida. Si ya estaba, no hace nada: gana el primer vencimiento. */
    void record(UUID orderId, Instant timedOutAt);

    boolean isTimedOut(UUID orderId);
}
