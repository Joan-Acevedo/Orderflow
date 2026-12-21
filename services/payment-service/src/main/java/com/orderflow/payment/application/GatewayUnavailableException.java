package com.orderflow.payment.application;

import java.util.UUID;

import com.orderflow.payment.domain.FailureReason;

/**
 * El gateway no llegó a decidir sobre el cobro, así que no hay desenlace que publicar. Revierte la
 * transacción y, al no estar entre los fallos permanentes (ADR-010), el mensaje se reintenta.
 *
 * <p>Pasa en dos casos: el gateway respondió con un motivo reintentable, o el circuit breaker no
 * dejó llamarlo (ADR-014). El mensaje distingue los dos, y es lo que se lee en el
 * {@code x-exception-message} de la DLQ.
 */
public class GatewayUnavailableException extends RuntimeException {

    public GatewayUnavailableException(UUID orderId, FailureReason reason) {
        super("El gateway no resolvió el cobro de la orden %s: %s".formatted(orderId, reason));
    }

    private GatewayUnavailableException(String message) {
        super(message);
    }

    /** El circuito estaba abierto: no se llamó al gateway. */
    public static GatewayUnavailableException circuitOpen(UUID orderId) {
        return new GatewayUnavailableException(
                "No se intentó el cobro de la orden %s: circuito abierto, el gateway se da por caído"
                        .formatted(orderId));
    }
}
