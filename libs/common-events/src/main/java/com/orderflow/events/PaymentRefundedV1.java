package com.orderflow.events;

import java.math.BigDecimal;
import java.util.Objects;
import java.util.UUID;

/**
 * Se devolvió el cobro de una orden que no llegó a confirmarse (RF-09, ADR-017). Hoy lo provoca solo
 * el vencimiento de la saga: {@code reason} es {@link OrderTimedOutV1#REASON}.
 *
 * <p>Reembolsar dos veces es un no-op: el segundo intento no emite este evento otra vez.
 */
public record PaymentRefundedV1(UUID orderId, UUID paymentId, UUID refundId, BigDecimal amount, String reason)
        implements EventData {

    public static final String TYPE = "payment.refunded.v1";

    public PaymentRefundedV1 {
        Objects.requireNonNull(orderId, "orderId");
        Objects.requireNonNull(paymentId, "paymentId");
        Objects.requireNonNull(refundId, "refundId");
        Objects.requireNonNull(amount, "amount");
        Objects.requireNonNull(reason, "reason");
    }

    @Override
    public String eventType() {
        return TYPE;
    }
}
