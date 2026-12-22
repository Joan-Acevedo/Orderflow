package com.orderflow.payment.application;

import java.util.UUID;

import com.orderflow.payment.domain.Refund;

/** Puerto de persistencia de las devoluciones (ADR-017). */
public interface RefundRepository {

    boolean existsForPayment(UUID paymentId);

    void save(Refund refund);
}
