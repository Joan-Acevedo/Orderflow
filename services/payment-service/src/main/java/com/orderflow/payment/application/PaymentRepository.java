package com.orderflow.payment.application;

import java.util.UUID;

import com.orderflow.payment.domain.Payment;

/** Puerto de persistencia de los cobros. Lo implementa la infraestructura JPA. */
public interface PaymentRepository {

    boolean existsForOrder(UUID orderId);

    void save(Payment payment);
}
