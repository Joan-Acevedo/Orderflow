package com.orderflow.payment.domain;

/**
 * Por qué falló el cobro. La clasificación transitorio/permanente vive AQUÍ y no en el
 * listener: es una propiedad del motivo, no de quién lo lea.
 *
 * <p>Un timeout del gateway mejora esperando; una tarjeta rechazada no mejora nunca. Esa
 * distinción es la que viaja en {@code retriable} dentro de {@code payment.failed.v1}, y la que
 * decidirá si el cobro se reintenta cuando existan los escalones de retry (tarea 3.2, ADR-010).
 */
public enum FailureReason {
    CARD_DECLINED(false),
    INSUFFICIENT_FUNDS(false),
    GATEWAY_TIMEOUT(true);

    private final boolean retriable;

    FailureReason(boolean retriable) {
        this.retriable = retriable;
    }

    public boolean isRetriable() {
        return retriable;
    }
}
