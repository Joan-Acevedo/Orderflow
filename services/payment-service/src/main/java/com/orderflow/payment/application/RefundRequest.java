package com.orderflow.payment.application;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Lo que se le pide al gateway para devolver un cobro. El {@code paymentId} es la clave de
 * idempotencia que un proveedor real usaría para no devolver dos veces el mismo cobro (ADR-017).
 */
public record RefundRequest(UUID paymentId, UUID orderId, BigDecimal amount, String currency) {}
