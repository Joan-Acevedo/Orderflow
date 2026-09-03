package com.orderflow.payment.domain;

/**
 * Lo que respondió el gateway. Sellado: los dos desenlaces se tratan siempre, porque un cobro
 * sin evento de salida deja la orden esperando en INVENTORY_RESERVED hasta el timeout de saga.
 *
 * <p>En el Sprint 3 aparecerá un tercer caso —el circuito abierto (tarea 3.5)— que no es un
 * desenlace del cobro sino la negativa a intentarlo, y que se clasificará como transitorio.
 */
public sealed interface GatewayOutcome {

    record Authorized(String authorizationCode) implements GatewayOutcome {}

    record Declined(FailureReason reason) implements GatewayOutcome {}
}
