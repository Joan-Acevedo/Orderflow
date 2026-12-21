package com.orderflow.payment.application;

import com.orderflow.payment.domain.GatewayOutcome;

/**
 * Puerto hacia el proveedor de pago. Lo implementa el simulador determinista
 * (docs/PLAN.md §5.3), envuelto por el circuit breaker (ADR-014). Quien lo use recibe
 * {@link GatewayOutcome.NotAttempted} cuando el circuito está abierto.
 */
public interface PaymentGateway {

    GatewayOutcome charge(ChargeRequest request);
}
