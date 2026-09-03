package com.orderflow.payment.domain;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Un intento de cobro cerrado. Java puro: nada de Spring, JPA ni Jackson (invariante 4).
 *
 * <p>Es inmutable a propósito: un cobro no cambia de desenlace. Si hubiera que reintentar,
 * sería un intento nuevo, no una mutación de este. Hay como mucho uno por orden —lo garantiza
 * el {@code UNIQUE (order_id)} de la tabla.
 */
public final class Payment {

    private static final Pattern CURRENCY = Pattern.compile("^[A-Z]{3}$");

    private final UUID id;
    private final UUID orderId;
    private final BigDecimal amount;
    private final String currency;
    private final PaymentStatus status;
    private final String authorizationCode;
    private final FailureReason failureReason;
    private final Instant createdAt;

    private Payment(
            UUID id,
            UUID orderId,
            BigDecimal amount,
            String currency,
            PaymentStatus status,
            String authorizationCode,
            FailureReason failureReason,
            Instant createdAt) {
        this.id = id;
        this.orderId = orderId;
        this.amount = amount;
        this.currency = currency;
        this.status = status;
        this.authorizationCode = authorizationCode;
        this.failureReason = failureReason;
        this.createdAt = createdAt;
    }

    public static Payment succeeded(UUID orderId, BigDecimal amount, String currency, String authorizationCode) {
        Objects.requireNonNull(authorizationCode, "authorizationCode");
        if (authorizationCode.isBlank()) {
            throw new IllegalArgumentException("Un cobro autorizado tiene código de autorización");
        }
        return new Payment(
                UUID.randomUUID(),
                validarOrden(orderId),
                validarImporte(amount),
                validarDivisa(currency),
                PaymentStatus.SUCCEEDED,
                authorizationCode,
                null,
                Instant.now());
    }

    public static Payment failed(UUID orderId, BigDecimal amount, String currency, FailureReason reason) {
        Objects.requireNonNull(reason, "reason");
        return new Payment(
                UUID.randomUUID(),
                validarOrden(orderId),
                validarImporte(amount),
                validarDivisa(currency),
                PaymentStatus.FAILED,
                null,
                reason,
                Instant.now());
    }

    /** Rehidrata desde la persistencia. No valida: la fila ya pasó por una fábrica. */
    public static Payment rehydrate(
            UUID id,
            UUID orderId,
            BigDecimal amount,
            String currency,
            PaymentStatus status,
            String authorizationCode,
            FailureReason failureReason,
            Instant createdAt) {
        return new Payment(id, orderId, amount, currency, status, authorizationCode, failureReason, createdAt);
    }

    private static UUID validarOrden(UUID orderId) {
        return Objects.requireNonNull(orderId, "orderId");
    }

    private static BigDecimal validarImporte(BigDecimal amount) {
        Objects.requireNonNull(amount, "amount");
        if (amount.signum() < 0) {
            throw new IllegalArgumentException("amount negativo: " + amount);
        }
        if (amount.scale() > 2) {
            throw new IllegalArgumentException("amount con más de 2 decimales: " + amount);
        }
        // escala fija en 2: el importe cobrado y el publicado en el evento son el mismo número
        return amount.setScale(2, RoundingMode.UNNECESSARY);
    }

    private static String validarDivisa(String currency) {
        Objects.requireNonNull(currency, "currency");
        if (!CURRENCY.matcher(currency).matches()) {
            throw new IllegalArgumentException("currency debe ser ISO-4217 en mayúsculas: " + currency);
        }
        return currency;
    }

    public UUID id() {
        return id;
    }

    public UUID orderId() {
        return orderId;
    }

    public BigDecimal amount() {
        return amount;
    }

    public String currency() {
        return currency;
    }

    public PaymentStatus status() {
        return status;
    }

    public String authorizationCode() {
        return authorizationCode;
    }

    public FailureReason failureReason() {
        return failureReason;
    }

    public Instant createdAt() {
        return createdAt;
    }
}
