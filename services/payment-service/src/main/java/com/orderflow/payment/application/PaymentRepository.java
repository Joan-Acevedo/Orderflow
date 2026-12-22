package com.orderflow.payment.application;

import java.util.Optional;
import java.util.UUID;

import com.orderflow.payment.domain.Payment;

/** Puerto de persistencia de los cobros. Lo implementa la infraestructura JPA. */
public interface PaymentRepository {

    boolean existsForOrder(UUID orderId);

    /** El cobro de la orden, si lo hubo. Hay como mucho uno ({@code UNIQUE (order_id)}). */
    Optional<Payment> findByOrderId(UUID orderId);

    void save(Payment payment);
}
