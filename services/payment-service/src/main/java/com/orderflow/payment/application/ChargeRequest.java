package com.orderflow.payment.application;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Lo que se le pide al gateway. Lleva el {@code orderId} porque es la clave de idempotencia
 * que un proveedor real usaría para no cobrar dos veces el mismo pedido.
 */
public record ChargeRequest(UUID orderId, BigDecimal amount, String currency) {}
