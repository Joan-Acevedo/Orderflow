package com.orderflow.payment.infrastructure.gateway;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.orderflow.payment.application.ChargeRequest;
import com.orderflow.payment.application.PaymentGateway;
import com.orderflow.payment.application.RefundRequest;
import com.orderflow.payment.domain.GatewayOutcome;
import com.orderflow.payment.domain.RefundOutcome;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;

/**
 * Circuit breaker alrededor del gateway de pago (docs/PLAN.md §5.3, ADR-014). Con el gateway
 * caído, deja de llamarlo y devuelve {@link GatewayOutcome.NotAttempted} al instante, en vez de
 * esperar la latencia del proveedor en cada intento de cada mensaje.
 *
 * <p>Es un decorador y no una anotación: no hay proxy que una llamada interna se salte sin avisar,
 * y se prueba con un {@code new}, sin Spring.
 */
public final class CircuitBreakingPaymentGateway implements PaymentGateway {

    /**
     * Instancia de {@code resilience4j.circuitbreaker.instances} y valor de la etiqueta {@code name}
     * de {@code resilience4j.circuitbreaker.state}.
     */
    public static final String CIRCUIT_BREAKER = "payment-gateway";

    private static final Logger log = LoggerFactory.getLogger(CircuitBreakingPaymentGateway.class);

    private final PaymentGateway delegate;
    private final CircuitBreaker circuitBreaker;

    public CircuitBreakingPaymentGateway(PaymentGateway delegate, CircuitBreaker circuitBreaker) {
        this.delegate = delegate;
        this.circuitBreaker = circuitBreaker;
    }

    @Override
    public GatewayOutcome charge(ChargeRequest request) {
        try {
            // Una excepción del gateway se cuenta como fallo y se relanza tal cual: el clasificador
            // del consumidor decide qué hacer con ella, no este decorador.
            return circuitBreaker.executeSupplier(() -> delegate.charge(request));
        } catch (CallNotPermittedException e) {
            // DEBUG: con el circuito abierto pasa en cada intento, y el dispatcher ya registra el
            // reintento con el motivo. El cambio de estado se avisa en WARN, una sola vez.
            log.debug(
                    "circuito {} en {}: no se intenta el cobro de la orden {}",
                    circuitBreaker.getName(),
                    circuitBreaker.getState(),
                    request.orderId());
            return new GatewayOutcome.NotAttempted();
        }
    }

    /**
     * La devolución pasa por el mismo circuito que el cobro: es el mismo proveedor, y si está caído
     * para cobrar lo está para devolver (ADR-017).
     */
    @Override
    public RefundOutcome refund(RefundRequest request) {
        try {
            return circuitBreaker.executeSupplier(() -> delegate.refund(request));
        } catch (CallNotPermittedException e) {
            log.debug(
                    "circuito {} en {}: no se intenta devolver el cobro {} de la orden {}",
                    circuitBreaker.getName(),
                    circuitBreaker.getState(),
                    request.paymentId(),
                    request.orderId());
            return new RefundOutcome.NotAttempted();
        }
    }

    /**
     * Qué resultado cuenta como fallo del gateway (ADR-014): uno que dice que el gateway no está
     * sano, como el timeout. Una tarjeta rechazada es la respuesta correcta de un proveedor que
     * funciona; contarla abriría el circuito con una oleada de rechazos y bloquearía los cobros
     * buenos. Las excepciones no pasan por aquí: Resilience4j las cuenta todas.
     */
    public static boolean cuentaComoFallo(Object resultado) {
        return resultado instanceof GatewayOutcome.Declined rechazado
                && rechazado.reason().isRetriable();
    }
}
