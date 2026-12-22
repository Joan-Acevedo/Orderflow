package com.orderflow.payment.domain;

/**
 * Lo que respondió el gateway a un reembolso (ADR-017). Sellado, como {@link GatewayOutcome}: todos
 * los casos se tratan siempre.
 *
 * <p>No hay reembolso rechazado: el simulador siempre devuelve el dinero. Con un proveedor real
 * habría que modelarlo, y avisar con un evento propio.
 */
public sealed interface RefundOutcome {

    record Refunded(String refundCode) implements RefundOutcome {}

    /** No se llamó al gateway: el circuit breaker lo dio por caído (ADR-014). Se reintenta. */
    record NotAttempted() implements RefundOutcome {}
}
