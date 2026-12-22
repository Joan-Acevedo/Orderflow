package com.orderflow.order.infrastructure.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.OrderLine;

import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * Las series que existen a cero desde el arranque (ADR-021). Que se cuenten al comitear y no antes
 * lo prueba {@link SagaMetricsIT}, con transacciones de verdad.
 */
class MicrometerSagaMetricsTest {

    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

    @Test
    void constructor_alArrancar_registraACeroCadaCierreQueLosContratosPermiten() {
        new MicrometerSagaMetrics(meters);

        // la lista va escrita a mano: un motivo nuevo en un contrato tiene que pasar por aquí
        assertThat(meters.find(MicrometerSagaMetrics.METRIC_TERMINAL).counters())
                .allSatisfy(c -> assertThat(c.count()).isZero())
                .extracting(c -> c.getId().getTag("status"), c -> c.getId().getTag("reason"))
                .containsExactlyInAnyOrder(
                        tuple("CONFIRMED", MicrometerSagaMetrics.NO_REASON),
                        tuple("CANCELLED", "OUT_OF_STOCK"),
                        tuple("CANCELLED", "UNKNOWN_SKU"),
                        tuple("CANCELLED", "CARD_DECLINED"),
                        tuple("CANCELLED", "INSUFFICIENT_FUNDS"),
                        tuple("CANCELLED", "GATEWAY_TIMEOUT"),
                        tuple("CANCELLED", "SAGA_TIMEOUT"));
    }

    @Test
    void constructor_alArrancar_registraACeroLasOrdenesYLaDuracionDeCadaDesenlace() {
        new MicrometerSagaMetrics(meters);

        assertThat(meters.get(MicrometerSagaMetrics.METRIC_CREATED).counter().count())
                .isZero();
        assertThat(meters.find(MicrometerSagaMetrics.METRIC_SAGA_DURATION).timers())
                .allSatisfy(t -> assertThat(t.count()).isZero())
                .extracting(t -> t.getId().getTag("outcome"))
                .containsExactlyInAnyOrder("confirmed", "cancelled");
    }

    @Test
    void orderCreated_trasVaciarseElRegistro_sigueContando() {
        MicrometerSagaMetrics metrics = new MicrometerSagaMetrics(meters);
        meters.clear();

        // sin transacción activa se cuenta en el acto
        metrics.orderCreated(orden());

        assertThat(meters.find(MicrometerSagaMetrics.METRIC_CREATED).counters())
                .extracting(Meter::getId)
                .hasSize(1);
        assertThat(meters.get(MicrometerSagaMetrics.METRIC_CREATED).counter().count())
                .isEqualTo(1);
    }

    private static Order orden() {
        return Order.create(UUID.randomUUID(), "EUR", List.of(new OrderLine("SKU-001", 1, new BigDecimal("10.00"))));
    }
}
