package com.orderflow.payment.domain;

/**
 * Por qué falló el cobro. La clasificación transitorio/permanente vive AQUÍ y no en el
 * listener: es una propiedad del motivo, no de quién lo lea.
 *
 * <p>Un timeout del gateway mejora esperando; una tarjeta rechazada no mejora nunca. Esa
 * distinción es la que viaja en {@code retriable} dentro de {@code payment.failed.v1}, y la que
 * en el Sprint 3 decidirá entre escalón de retry y DLQ inmediata (tarea 3.1).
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
