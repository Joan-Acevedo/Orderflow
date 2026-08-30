package com.orderflow.order.application;

/**
 * Qué hizo la orden con un evento de la saga. Se guarda en {@code order_event_log.outcome}.
 *
 * <p>{@code IGNORED_OUT_OF_ORDER} <b>no es un error</b> (docs/PLAN.md §4.4): significa que el
 * evento llegó cuando la orden ya no podía atenderlo —duplicado, adelantado o tardío— y se hace
 * ack. Que el sistema tolere el desorden sin romperse es parte de la garantía que vende, así
 * que queda registrado en el timeline en vez de desaparecer en un log.
 */
public enum SagaEventOutcome {
    APPLIED,
    IGNORED_OUT_OF_ORDER
}
