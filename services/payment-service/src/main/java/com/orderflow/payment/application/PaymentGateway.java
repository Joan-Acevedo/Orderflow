package com.orderflow.payment.application;

import com.orderflow.payment.domain.GatewayOutcome;

/**
 * Puerto hacia el proveedor de pago. Lo implementa el simulador determinista
 * (docs/PLAN.md §5.3); en el Sprint 3 se envuelve con el circuit breaker (tarea 3.5).
 */
public interface PaymentGateway {

    GatewayOutcome charge(ChargeRequest request);
}
