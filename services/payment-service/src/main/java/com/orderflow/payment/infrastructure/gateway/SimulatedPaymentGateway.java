package com.orderflow.payment.infrastructure.gateway;

import java.util.Locale;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.orderflow.payment.application.ChargeRequest;
import com.orderflow.payment.application.PaymentGateway;
import com.orderflow.payment.application.RefundRequest;
import com.orderflow.payment.domain.FailureReason;
import com.orderflow.payment.domain.GatewayOutcome;
import com.orderflow.payment.domain.RefundOutcome;
import com.orderflow.payment.infrastructure.gateway.PaymentSimulatorProperties.Outcome;

/**
 * Gateway de pago simulado (docs/PLAN.md §5.3): traduce la decisión del {@link PaymentSimulator}
 * a un {@link GatewayOutcome} y añade la latencia configurada.
 *
 * <p>La latencia no es decorado: sin ella el cobro es instantáneo, la transacción dura
 * microsegundos y el sistema nunca enseña cómo se comporta con un proveedor lento —que es
 * exactamente la condición que hace falta para que el circuit breaker signifique algo.
 *
 * <p>No es un bean: lo crea {@link PaymentGatewayConfiguration} dentro del
 * {@link CircuitBreakingPaymentGateway}, para que nadie lo inyecte sin el circuito.
 */
public class SimulatedPaymentGateway implements PaymentGateway {

    private static final Logger log = LoggerFactory.getLogger(SimulatedPaymentGateway.class);

    private final PaymentSimulator simulator;
    private final PaymentSimulatorProperties properties;

    public SimulatedPaymentGateway(PaymentSimulatorProperties properties) {
        this.properties = properties;
        this.simulator = new PaymentSimulator(properties);
    }

    @Override
    public GatewayOutcome charge(ChargeRequest request) {
        simularLatencia();
        Outcome decision = simulator.decide(request.orderId(), request.amount());
        log.debug("simulador: orden {} importe {} → {}", request.orderId(), request.amount(), decision);
        return switch (decision) {
            case SUCCESS -> new GatewayOutcome.Authorized(codigoDeAutorizacion());
            case CARD_DECLINED -> new GatewayOutcome.Declined(FailureReason.CARD_DECLINED);
            case INSUFFICIENT_FUNDS -> new GatewayOutcome.Declined(FailureReason.INSUFFICIENT_FUNDS);
            case GATEWAY_TIMEOUT -> new GatewayOutcome.Declined(FailureReason.GATEWAY_TIMEOUT);
            // FLAKY_3_TIMES nunca sale de decide(): se resuelve allí a GATEWAY_TIMEOUT o SUCCESS
            case FLAKY_3_TIMES -> throw new IllegalStateException("FLAKY_3_TIMES debió resolverse en el simulador");
        };
    }

    /**
     * Siempre devuelve el dinero, con la misma latencia que un cobro (ADR-017). Las reglas por
     * importe no aplican: deciden cómo responde el gateway a un cobro, y aquí ya hubo uno autorizado.
     */
    @Override
    public RefundOutcome refund(RefundRequest request) {
        simularLatencia();
        log.debug("simulador: devolución del cobro {} de la orden {}", request.paymentId(), request.orderId());
        return new RefundOutcome.Refunded("RFND-" + sufijoAleatorio());
    }

    private void simularLatencia() {
        long millis = properties.latency().toMillis();
        if (millis <= 0) {
            return;
        }
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            // apagando el contenedor de listeners: se restaura la marca y se aborta la llamada
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Llamada al gateway interrumpida durante la latencia simulada", e);
        }
    }

    private static String codigoDeAutorizacion() {
        return "AUTH-" + sufijoAleatorio();
    }

    private static String sufijoAleatorio() {
        return UUID.randomUUID().toString().substring(0, 8).toUpperCase(Locale.ROOT);
    }
}
