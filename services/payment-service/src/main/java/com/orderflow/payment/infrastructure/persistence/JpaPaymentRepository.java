package com.orderflow.payment.infrastructure.persistence;

import java.util.Optional;
import java.util.UUID;

import org.springframework.stereotype.Repository;

import com.orderflow.payment.application.PaymentRepository;
import com.orderflow.payment.domain.Payment;

/** Adaptador del puerto de cobros: traduce dominio ↔ entidad JPA. */
@Repository
public class JpaPaymentRepository implements PaymentRepository {

    private final PaymentJpaRepository jpa;

    public JpaPaymentRepository(PaymentJpaRepository jpa) {
        this.jpa = jpa;
    }

    @Override
    public boolean existsForOrder(UUID orderId) {
        return jpa.existsByOrderId(orderId);
    }

    @Override
    public Optional<Payment> findByOrderId(UUID orderId) {
        return jpa.findByOrderId(orderId)
                .map(entity -> Payment.rehydrate(
                        entity.getId(),
                        entity.getOrderId(),
                        entity.getAmount(),
                        entity.getCurrency(),
                        entity.getStatus(),
                        entity.getAuthorizationCode(),
                        entity.getFailureReason(),
                        entity.getCreatedAt()));
    }

    @Override
    public void save(Payment payment) {
        jpa.save(new PaymentEntity(
                payment.id(),
                payment.orderId(),
                payment.amount(),
                payment.currency(),
                payment.status(),
                payment.authorizationCode(),
                payment.failureReason(),
                payment.createdAt()));
    }
}
