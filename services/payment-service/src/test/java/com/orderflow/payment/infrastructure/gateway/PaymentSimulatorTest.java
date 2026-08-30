package com.orderflow.payment.infrastructure.gateway;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.orderflow.payment.infrastructure.gateway.PaymentSimulatorProperties.Outcome;
import com.orderflow.payment.infrastructure.gateway.PaymentSimulatorProperties.Rule;

/**
 * RF-05: el desenlace del cobro lo elige el importe, de forma determinista. Es lo que permite
 * que la demo provoque cada escenario con un POST distinto en vez de esperar a un fallo real.
 */
class PaymentSimulatorTest {

    /** Las mismas reglas y el mismo orden que `application.yml`. */
    private static PaymentSimulator simuladorDeProduccion() {
        return new PaymentSimulator(new PaymentSimulatorProperties(
                Duration.ofMillis(80),
                List.of(
                        new Rule(".13", null, Outcome.CARD_DECLINED),
                        new Rule(null, new BigDecimal("5000"), Outcome.GATEWAY_TIMEOUT),
                        new Rule(".99", null, Outcome.FLAKY_3_TIMES),
                        new Rule(".77", null, Outcome.INSUFFICIENT_FUNDS)),
                Outcome.SUCCESS));
    }

    @ParameterizedTest
    @CsvSource({
        "31.00,   SUCCESS",
        "31.13,   CARD_DECLINED",
        "31.77,   INSUFFICIENT_FUNDS",
        "5000.00, SUCCESS", // el umbral es estricto: 5000 no es "por encima de 5000"
        "5000.01, GATEWAY_TIMEOUT",
        "9999.00, GATEWAY_TIMEOUT"
    })
    void decide_segunElImporte_devuelveElDesenlaceDeLaPrimeraReglaQueCasa(String importe, Outcome esperado) {
        Outcome resultado = simuladorDeProduccion().decide(UUID.randomUUID(), new BigDecimal(importe));

        assertThat(resultado).isEqualTo(esperado);
    }

    @Test
    void decide_conImporteQueCasaDosReglas_ganaLaPrimeraDeclarada() {
        // 6000.99 casa "> 5000" y también ".99"; manda el orden del fichero de configuración
        Outcome resultado = simuladorDeProduccion().decide(UUID.randomUUID(), new BigDecimal("6000.99"));

        assertThat(resultado).isEqualTo(Outcome.GATEWAY_TIMEOUT);
    }

    @Test
    void decide_conImporteDeEscalaDistinta_normalizaAntesDeComparar() {
        // "31.1" y "31.10" son el mismo dinero, pero solo el segundo termina en ".10"
        PaymentSimulator simulador = new PaymentSimulator(new PaymentSimulatorProperties(
                Duration.ZERO, List.of(new Rule(".10", null, Outcome.CARD_DECLINED)), Outcome.SUCCESS));

        assertThat(simulador.decide(UUID.randomUUID(), new BigDecimal("31.1"))).isEqualTo(Outcome.CARD_DECLINED);
    }

    @Test
    void decide_conReglaFlaky_fallaTresVecesYALaCuartaPasa() {
        PaymentSimulator simulador = simuladorDeProduccion();
        UUID orderId = UUID.randomUUID();
        BigDecimal importe = new BigDecimal("31.99");

        for (int intento = 1; intento <= PaymentSimulator.INTENTOS_FALLIDOS_DE_FLAKY; intento++) {
            assertThat(simulador.decide(orderId, importe))
                    .as("intento %d", intento)
                    // falla con un motivo TRANSITORIO: el escenario que demuestra es
                    // "reintentar acaba funcionando"
                    .isEqualTo(Outcome.GATEWAY_TIMEOUT);
        }

        assertThat(simulador.decide(orderId, importe)).isEqualTo(Outcome.SUCCESS);
        assertThat(simulador.intentosDe(orderId)).isEqualTo(PaymentSimulator.INTENTOS_FALLIDOS_DE_FLAKY + 1);
    }

    @Test
    void decide_conReglaFlaky_cuentaLosIntentosPorOrdenYNoEnGlobal() {
        PaymentSimulator simulador = simuladorDeProduccion();
        UUID primera = UUID.randomUUID();
        UUID segunda = UUID.randomUUID();
        BigDecimal importe = new BigDecimal("31.99");

        simulador.decide(primera, importe);
        simulador.decide(primera, importe);
        simulador.decide(primera, importe);

        // la segunda orden empieza su propio escenario desde cero
        assertThat(simulador.decide(segunda, importe)).isEqualTo(Outcome.GATEWAY_TIMEOUT);
        assertThat(simulador.intentosDe(segunda)).isEqualTo(1);
    }

    @Test
    void decide_sinReglas_devuelveElDesenlacePorDefecto() {
        PaymentSimulator simulador =
                new PaymentSimulator(new PaymentSimulatorProperties(Duration.ZERO, List.of(), Outcome.CARD_DECLINED));

        assertThat(simulador.decide(UUID.randomUUID(), new BigDecimal("10.00"))).isEqualTo(Outcome.CARD_DECLINED);
    }

    @Test
    void rule_sinNingunaCondicion_seRechazaAlConstruirla() {
        // una regla así casaría con todo y dejaría muertas a las siguientes: mejor romper
        // el arranque que dar un simulador que responde siempre lo mismo
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new Rule(null, null, Outcome.SUCCESS))
                .withMessageContaining("no tiene condición");
    }
}
