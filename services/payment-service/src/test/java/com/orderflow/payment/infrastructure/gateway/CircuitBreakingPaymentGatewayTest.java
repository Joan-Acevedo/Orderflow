package com.orderflow.payment.infrastructure.gateway;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;

import com.orderflow.payment.application.ChargeRequest;
import com.orderflow.payment.application.PaymentGateway;
import com.orderflow.payment.application.RefundRequest;
import com.orderflow.payment.domain.FailureReason;
import com.orderflow.payment.domain.GatewayOutcome;
import com.orderflow.payment.domain.RefundOutcome;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;

/**
 * La regla de ADR-014 sin Spring ni broker: qué cuenta como fallo y qué pasa con el circuito
 * abierto. La configuración real y la métrica las prueba {@code CircuitBreakerIT}.
 */
class CircuitBreakingPaymentGatewayTest {

    /** Ventana pequeña: el comportamiento es el mismo con 4 llamadas que con 20. */
    private static final int VENTANA = 4;

    private static final ChargeRequest PETICION = new ChargeRequest(UUID.randomUUID(), new BigDecimal("31.00"), "EUR");

    private static final RefundRequest DEVOLUCION =
            new RefundRequest(UUID.randomUUID(), UUID.randomUUID(), new BigDecimal("31.00"), "EUR");

    /** Gateway de mentira que responde lo que se le diga y cuenta cuántas veces lo llamaron. */
    private static final class GatewayFalso implements PaymentGateway {

        private final Supplier<GatewayOutcome> respuesta;
        private int llamadas;

        GatewayFalso(Supplier<GatewayOutcome> respuesta) {
            this.respuesta = respuesta;
        }

        @Override
        public GatewayOutcome charge(ChargeRequest request) {
            llamadas++;
            return respuesta.get();
        }

        @Override
        public RefundOutcome refund(RefundRequest request) {
            llamadas++;
            return new RefundOutcome.Refunded("RFND-1");
        }
    }

    /** Lo mismo que cablea PaymentGatewayConfiguration, con la ventana reducida. */
    private static CircuitBreaker circuito() {
        return CircuitBreaker.of(
                "test",
                CircuitBreakerConfig.custom()
                        .slidingWindowSize(VENTANA)
                        .minimumNumberOfCalls(VENTANA)
                        .failureRateThreshold(50)
                        // que no pase solo a HALF_OPEN mientras corre el test
                        .waitDurationInOpenState(Duration.ofHours(1))
                        .recordResult(CircuitBreakingPaymentGateway::cuentaComoFallo)
                        .build());
    }

    private static void cobrar(PaymentGateway gateway, int veces) {
        for (int i = 0; i < veces; i++) {
            gateway.charge(PETICION);
        }
    }

    @Test
    void charge_conTimeoutsDelGateway_abreElCircuito() {
        CircuitBreaker circuito = circuito();
        GatewayFalso gateway = new GatewayFalso(() -> new GatewayOutcome.Declined(FailureReason.GATEWAY_TIMEOUT));
        CircuitBreakingPaymentGateway conCircuito = new CircuitBreakingPaymentGateway(gateway, circuito);

        cobrar(conCircuito, VENTANA);

        assertThat(circuito.getState()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(circuito.getMetrics().getNumberOfFailedCalls()).isEqualTo(VENTANA);
    }

    @Test
    void charge_conTarjetasRechazadas_noCuentaFallosNiAbreElCircuito() {
        CircuitBreaker circuito = circuito();
        GatewayFalso gateway = new GatewayFalso(() -> new GatewayOutcome.Declined(FailureReason.CARD_DECLINED));
        CircuitBreakingPaymentGateway conCircuito = new CircuitBreakingPaymentGateway(gateway, circuito);

        cobrar(conCircuito, VENTANA);

        // un rechazo es la respuesta correcta de un gateway sano: el desenlace pasa tal cual
        assertThat(conCircuito.charge(PETICION)).isEqualTo(new GatewayOutcome.Declined(FailureReason.CARD_DECLINED));
        assertThat(circuito.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(circuito.getMetrics().getNumberOfFailedCalls()).isZero();
    }

    @Test
    void charge_conElCircuitoAbierto_devuelveNotAttemptedSinLlamarAlGateway() {
        CircuitBreaker circuito = circuito();
        GatewayFalso gateway = new GatewayFalso(() -> new GatewayOutcome.Authorized("AUTH-1"));
        CircuitBreakingPaymentGateway conCircuito = new CircuitBreakingPaymentGateway(gateway, circuito);
        circuito.transitionToOpenState();

        GatewayOutcome desenlace = conCircuito.charge(PETICION);

        assertThat(desenlace).isInstanceOf(GatewayOutcome.NotAttempted.class);
        assertThat(gateway.llamadas).isZero();
        assertThat(circuito.getMetrics().getNumberOfNotPermittedCalls()).isEqualTo(1);
    }

    @Test
    void charge_siElGatewayLanza_cuentaElFalloYRelanzaLaMismaExcepcion() {
        CircuitBreaker circuito = circuito();
        IllegalStateException caida = new IllegalStateException("conexión rechazada");
        GatewayFalso gateway = new GatewayFalso(() -> {
            throw caida;
        });
        CircuitBreakingPaymentGateway conCircuito = new CircuitBreakingPaymentGateway(gateway, circuito);

        // la excepción no se traduce: la clasifica el consumidor (ADR-010), no el decorador
        assertThatThrownBy(() -> conCircuito.charge(PETICION)).isSameAs(caida);
        assertThat(circuito.getMetrics().getNumberOfFailedCalls()).isEqualTo(1);
    }

    @Test
    void refund_conElCircuitoAbierto_devuelveNotAttemptedSinLlamarAlGateway() {
        CircuitBreaker circuito = circuito();
        GatewayFalso gateway = new GatewayFalso(() -> new GatewayOutcome.Authorized("AUTH-1"));
        CircuitBreakingPaymentGateway conCircuito = new CircuitBreakingPaymentGateway(gateway, circuito);
        circuito.transitionToOpenState();

        RefundOutcome desenlace = conCircuito.refund(DEVOLUCION);

        // el mismo proveedor: si está caído para cobrar, lo está para devolver (ADR-017)
        assertThat(desenlace).isInstanceOf(RefundOutcome.NotAttempted.class);
        assertThat(gateway.llamadas).isZero();
        assertThat(circuito.getMetrics().getNumberOfNotPermittedCalls()).isEqualTo(1);
    }

    @Test
    void refund_conElCircuitoCerrado_pasaElDesenlaceYCuentaComoLlamadaSana() {
        CircuitBreaker circuito = circuito();
        GatewayFalso gateway = new GatewayFalso(() -> new GatewayOutcome.Authorized("AUTH-1"));
        CircuitBreakingPaymentGateway conCircuito = new CircuitBreakingPaymentGateway(gateway, circuito);

        RefundOutcome desenlace = conCircuito.refund(DEVOLUCION);

        assertThat(desenlace).isEqualTo(new RefundOutcome.Refunded("RFND-1"));
        assertThat(gateway.llamadas).isEqualTo(1);
        assertThat(circuito.getMetrics().getNumberOfSuccessfulCalls()).isEqualTo(1);
    }
}
