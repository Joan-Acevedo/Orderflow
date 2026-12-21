package com.orderflow.payment.domain;

/**
 * Lo que respondió el gateway. Sellado: todos los casos se tratan siempre, porque un cobro sin
 * evento de salida deja la orden esperando en INVENTORY_RESERVED hasta el timeout de saga.
 *
 * <p>{@link NotAttempted} no es un desenlace del cobro sino la negativa a intentarlo: el circuito
 * está abierto (ADR-014). Igual que un timeout, no dice que el cobro fallara, así que se reintenta
 * y no publica nada.
 */
public sealed interface GatewayOutcome {

    record Authorized(String authorizationCode) implements GatewayOutcome {}

    record Declined(FailureReason reason) implements GatewayOutcome {}

    /** No se llamó al gateway: el circuit breaker lo dio por caído y rechazó el intento. */
    record NotAttempted() implements GatewayOutcome {}
}
