package com.orderflow.payment.application;

import com.orderflow.payment.domain.GatewayOutcome;
import com.orderflow.payment.domain.RefundOutcome;

/**
 * Puerto hacia el proveedor de pago. Lo implementa el simulador determinista
 * (docs/PLAN.md §5.3), envuelto por el circuit breaker (ADR-014). Quien lo use recibe
 * {@code NotAttempted} cuando el circuito está abierto, tanto al cobrar como al devolver.
 */
public interface PaymentGateway {

    GatewayOutcome charge(ChargeRequest request);

    /** Devuelve entero un cobro autorizado (ADR-017). */
    RefundOutcome refund(RefundRequest request);
}
