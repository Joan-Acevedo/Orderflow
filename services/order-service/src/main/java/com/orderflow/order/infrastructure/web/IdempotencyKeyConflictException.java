package com.orderflow.order.infrastructure.web;

/** La misma Idempotency-Key llegó con un cuerpo distinto: reuso indebido de la clave. */
public class IdempotencyKeyConflictException extends RuntimeException {

    public IdempotencyKeyConflictException(String key) {
        super("La Idempotency-Key '" + key + "' ya fue usada con un cuerpo distinto");
    }
}
