package com.orderflow.payment.domain;

/**
 * Por qué falló el cobro. La clasificación transitorio/permanente vive AQUÍ y no en el
 * listener: es una propiedad del motivo, no de quién lo lea.
 *
 * <p>Un timeout del gateway mejora esperando, así que el cobro se reintenta y no se publica nada;
 * una tarjeta rechazada no mejora nunca y sale como {@code payment.failed.v1} (ADR-010).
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
