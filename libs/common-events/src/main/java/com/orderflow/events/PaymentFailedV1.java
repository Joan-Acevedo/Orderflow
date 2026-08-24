package com.orderflow.events;

import java.util.Objects;
import java.util.UUID;

/**
 * El cobro falló. {@code retriable} distingue el fallo transitorio del permanente para quien
 * decida reintentar; la saga en cualquier caso compensa y libera el stock.
 */
public record PaymentFailedV1(UUID orderId, Reason reason, boolean retriable) implements EventData {

    public static final String TYPE = "payment.failed.v1";

    public PaymentFailedV1 {
        Objects.requireNonNull(orderId, "orderId");
        Objects.requireNonNull(reason, "reason");
    }

    public enum Reason {
        CARD_DECLINED,
        INSUFFICIENT_FUNDS,
        GATEWAY_TIMEOUT
    }

    @Override
    public String eventType() {
        return TYPE;
    }
}
