package com.orderflow.payment.domain;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * La devolución de un cobro autorizado (ADR-017). Java puro: nada de Spring, JPA ni Jackson
 * (invariante 4).
 *
 * <p>Es un hecho aparte y no un cambio de estado del {@link Payment}: el cobro sigue siendo lo que
 * fue, y la devolución tiene su propio identificador, que viaja en {@code payment.refunded.v1}. Se
 * devuelve el importe entero, y hay como mucho una devolución por cobro: lo garantiza el
 * {@code UNIQUE (payment_id)} de la tabla.
 */
public final class Refund {

    private final UUID id;
    private final UUID paymentId;
    private final BigDecimal amount;
    private final String currency;
    private final String refundCode;
    private final String reason;
    private final Instant createdAt;

    private Refund(
            UUID id,
            UUID paymentId,
            BigDecimal amount,
            String currency,
            String refundCode,
            String reason,
            Instant createdAt) {
        this.id = id;
        this.paymentId = paymentId;
        this.amount = amount;
        this.currency = currency;
        this.refundCode = refundCode;
        this.reason = reason;
        this.createdAt = createdAt;
    }

    /**
     * Devuelve entero un cobro autorizado. Un cobro fallido no movió dinero, así que no hay nada que
     * devolver: pedirlo es un error del que llama, y no mejora reintentándolo.
     */
    public static Refund of(Payment payment, String refundCode, String reason) {
        Objects.requireNonNull(payment, "payment");
        if (payment.status() != PaymentStatus.SUCCEEDED) {
            throw new IllegalArgumentException("Solo se devuelve un cobro autorizado; el de la orden %s está %s"
                    .formatted(payment.orderId(), payment.status()));
        }
        return new Refund(
                UUID.randomUUID(),
                payment.id(),
                payment.amount(),
                payment.currency(),
                conTexto(refundCode, "refundCode"),
                conTexto(reason, "reason"),
                Instant.now());
    }

    private static String conTexto(String valor, String nombre) {
        Objects.requireNonNull(valor, nombre);
        if (valor.isBlank()) {
            throw new IllegalArgumentException(nombre + " vacío");
        }
        return valor;
    }

    public UUID id() {
        return id;
    }

    public UUID paymentId() {
        return paymentId;
    }

    public BigDecimal amount() {
        return amount;
    }

    public String currency() {
        return currency;
    }

    public String refundCode() {
        return refundCode;
    }

    public String reason() {
        return reason;
    }

    public Instant createdAt() {
        return createdAt;
    }
}
