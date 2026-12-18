package com.orderflow.order.application;

/**
 * Qué hizo la orden con un evento de la saga. Se guarda en {@code order_event_log.outcome}.
 *
 * <p>{@code IGNORED_OUT_OF_ORDER} <b>no es un error</b> (docs/PLAN.md §4.4): significa que el
 * evento llegó <b>tarde</b>, cuando la orden ya pasó por el estado que lo admitía o se fue por
 * otra rama, y se hace ack. Que el sistema tolere el desorden sin romperse es parte de la garantía
 * que vende, así que queda registrado en el timeline en vez de desaparecer en un log.
 *
 * <p>Un evento adelantado no tiene desenlace propio: se reintenta y su intento se revierte, así
 * que el timeline solo lo registra cuando por fin se aplica o se ignora (ADR-011). El nombre viene
 * de antes de esa distinción y se mantiene para no reescribir filas ni la API del timeline.
 */
public enum SagaEventOutcome {
    APPLIED,
    IGNORED_OUT_OF_ORDER
}
