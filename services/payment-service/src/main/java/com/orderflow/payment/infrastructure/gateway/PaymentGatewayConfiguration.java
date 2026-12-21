package com.orderflow.payment.infrastructure.gateway;

import static com.orderflow.payment.infrastructure.gateway.CircuitBreakingPaymentGateway.CIRCUIT_BREAKER;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.orderflow.payment.application.PaymentGateway;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.common.circuitbreaker.configuration.CircuitBreakerConfigCustomizer;

/**
 * Cablea el puerto {@link PaymentGateway}: el simulador envuelto por el circuit breaker. Es el
 * único bean del puerto, así que nadie puede inyectar el simulador sin el circuito por accidente.
 *
 * <p>Los números del circuito están en {@code resilience4j.circuitbreaker.instances.payment-gateway}
 * (application.yml). Lo que cuenta como fallo está aquí, en código, porque es una regla y no un
 * ajuste (ADR-014).
 */
@Configuration(proxyBeanMethods = false)
class PaymentGatewayConfiguration {

    private static final Logger log = LoggerFactory.getLogger(PaymentGatewayConfiguration.class);

    /**
     * Sin este predicado, el circuito no se abriría nunca: el simulador no lanza ante un timeout,
     * sino que lo devuelve como {@code Declined(GATEWAY_TIMEOUT)}, y Resilience4j por defecto solo
     * cuenta excepciones.
     */
    @Bean
    CircuitBreakerConfigCustomizer paymentGatewayFailurePolicy() {
        return CircuitBreakerConfigCustomizer.of(
                CIRCUIT_BREAKER, builder -> builder.recordResult(CircuitBreakingPaymentGateway::cuentaComoFallo));
    }

    @Bean
    PaymentGateway paymentGateway(PaymentSimulatorProperties simulator, CircuitBreakerRegistry circuitos) {
        // find y no circuitBreaker(name): con una errata en el YAML, el registro crearía en silencio
        // un circuito con la configuración por defecto (ventana de 100 llamadas, sin el predicado).
        CircuitBreaker circuito = circuitos
                .find(CIRCUIT_BREAKER)
                .orElseThrow(() -> new IllegalStateException(
                        "Falta resilience4j.circuitbreaker.instances." + CIRCUIT_BREAKER + " en la configuración"));
        circuito.getEventPublisher()
                .onStateTransition(evento ->
                        log.warn("circuito {}: {}", evento.getCircuitBreakerName(), evento.getStateTransition()));
        return new CircuitBreakingPaymentGateway(new SimulatedPaymentGateway(simulator), circuito);
    }
}
