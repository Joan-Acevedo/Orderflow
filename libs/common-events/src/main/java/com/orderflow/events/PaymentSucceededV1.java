package com.orderflow.events;

import java.math.BigDecimal;
import java.util.Objects;
import java.util.UUID;

/** El gateway autorizó el cobro de la orden. */
public record PaymentSucceededV1(UUID orderId, UUID paymentId, BigDecimal amount, String authorizationCode)
        implements EventData {

    public static final String TYPE = "payment.succeeded.v1";

    public PaymentSucceededV1 {
        Objects.requireNonNull(orderId, "orderId");
        Objects.requireNonNull(paymentId, "paymentId");
        Objects.requireNonNull(amount, "amount");
        Objects.requireNonNull(authorizationCode, "authorizationCode");
    }

    @Override
    public String eventType() {
        return TYPE;
    }
}
