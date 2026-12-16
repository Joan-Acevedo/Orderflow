package com.orderflow.payment.application;

import java.util.UUID;

import com.orderflow.payment.domain.FailureReason;

/**
 * El gateway no llegó a decidir sobre el cobro, así que no hay desenlace que publicar. Revierte la
 * transacción y, al no estar entre los fallos permanentes (ADR-010), el mensaje se reintenta.
 */
public class GatewayUnavailableException extends RuntimeException {

    public GatewayUnavailableException(UUID orderId, FailureReason reason) {
        super("El gateway no resolvió el cobro de la orden %s: %s".formatted(orderId, reason));
    }
}
