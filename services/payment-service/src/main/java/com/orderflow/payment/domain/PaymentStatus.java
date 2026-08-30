package com.orderflow.payment.domain;

/** Desenlace de un intento de cobro. Ambos son terminales: no se reintenta un cobro cerrado. */
public enum PaymentStatus {
    SUCCEEDED,
    FAILED
}
