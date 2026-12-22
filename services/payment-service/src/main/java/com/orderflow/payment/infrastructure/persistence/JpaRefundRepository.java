package com.orderflow.payment.infrastructure.persistence;

import java.util.UUID;

import org.springframework.stereotype.Repository;

import com.orderflow.payment.application.RefundRepository;
import com.orderflow.payment.domain.Refund;

/** Adaptador del puerto de devoluciones: traduce dominio ↔ entidad JPA. */
@Repository
public class JpaRefundRepository implements RefundRepository {

    private final RefundJpaRepository jpa;

    public JpaRefundRepository(RefundJpaRepository jpa) {
        this.jpa = jpa;
    }

    @Override
    public boolean existsForPayment(UUID paymentId) {
        return jpa.existsByPaymentId(paymentId);
    }

    @Override
    public void save(Refund refund) {
        jpa.save(new RefundEntity(
                refund.id(),
                refund.paymentId(),
                refund.amount(),
                refund.currency(),
                refund.refundCode(),
                refund.reason(),
                refund.createdAt()));
    }
}
