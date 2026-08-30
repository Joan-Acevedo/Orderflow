package com.orderflow.payment.infrastructure.gateway;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Reglas del gateway simulado (docs/PLAN.md §5.3). Se evalúan **por monto** y en orden: la
 * primera que casa decide. Esto es lo que hace la demo reproducible — el importe del POST elige
 * el desenlace, sin tocar configuración ni esperar a que falle algo de verdad.
 *
 * <p>El plan escribía la clave de respaldo como {@code default}; aquí es
 * {@code default-outcome} porque {@code default} es una palabra reservada de Java y no puede
 * nombrar un componente de record.
 */
@ConfigurationProperties("payment.simulator")
public record PaymentSimulatorProperties(Duration latency, List<Rule> rules, Outcome defaultOutcome) {

    public PaymentSimulatorProperties {
        latency = latency != null ? latency : Duration.ofMillis(80);
        rules = rules != null ? List.copyOf(rules) : List.of();
        defaultOutcome = defaultOutcome != null ? defaultOutcome : Outcome.SUCCESS;
    }

    /** Qué responde el gateway. {@code FLAKY_3_TIMES} falla tres veces y a la cuarta pasa. */
    public enum Outcome {
        SUCCESS,
        CARD_DECLINED,
        INSUFFICIENT_FUNDS,
        GATEWAY_TIMEOUT,
        FLAKY_3_TIMES
    }

    /**
     * Una condición sobre el importe y el desenlace que provoca. Las condiciones presentes se
     * combinan con Y; una regla sin ninguna casaría con todo y silenciaría a las de debajo, así
     * que se rechaza al arrancar en vez de dar un simulador que siempre responde lo mismo.
     */
    public record Rule(String whenAmountEndsWith, BigDecimal whenAmountAbove, Outcome then) {

        public Rule {
            if (then == null) {
                throw new IllegalArgumentException("Una regla del simulador declara su desenlace en 'then'");
            }
            if (whenAmountEndsWith == null && whenAmountAbove == null) {
                throw new IllegalArgumentException(
                        "La regla " + then + " no tiene condición: casaría con todo y anularía a las siguientes");
            }
        }

        public boolean matches(BigDecimal amount) {
            if (whenAmountEndsWith != null && !amount.toPlainString().endsWith(whenAmountEndsWith)) {
                return false;
            }
            return whenAmountAbove == null || amount.compareTo(whenAmountAbove) > 0;
        }
    }
}
