package com.orderflow.order.infrastructure.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestConstructor;
import org.springframework.transaction.support.TransactionTemplate;

import com.orderflow.events.InventoryReleasedV1;
import com.orderflow.events.InventoryReservationFailedV1;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.OrderTimedOutV1;
import com.orderflow.events.PaymentSucceededV1;
import com.orderflow.order.application.ApplySagaEventService;
import com.orderflow.order.application.CreateOrderCommand;
import com.orderflow.order.application.CreateOrderService;
import com.orderflow.order.application.SagaEventCommand;
import com.orderflow.order.application.SagaTimeoutService;
import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.SagaTransition;
import com.orderflow.testing.AbstractIntegrationTest;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * RNF-08, ADR-021: las métricas de negocio de la saga cuentan cada orden que se crea y cada una que
 * se cierra, con su motivo y su duración, y solo si la transacción comitea.
 *
 * <p>Se llama a los casos de uso directamente, sin broker: lo que se prueba es qué cuentan, no cómo
 * llegan los eventos. El registro lo comparten los IT de este contexto, así que se miden deltas.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "orderflow.outbox.publisher.enabled=false")
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class SagaMetricsIT extends AbstractIntegrationTest {

    private static final Duration UMBRAL_DEL_TIMEOUT = Duration.ofMinutes(2);

    private final CreateOrderService crear;
    private final ApplySagaEventService aplicar;
    private final SagaTimeoutService timeouts;
    private final TransactionTemplate tx;
    private final JdbcTemplate jdbc;
    private final MeterRegistry meters;

    SagaMetricsIT(
            CreateOrderService crear,
            ApplySagaEventService aplicar,
            SagaTimeoutService timeouts,
            TransactionTemplate tx,
            JdbcTemplate jdbc,
            MeterRegistry meters) {
        this.crear = crear;
        this.aplicar = aplicar;
        this.timeouts = timeouts;
        this.tx = tx;
        this.jdbc = jdbc;
        this.meters = meters;
    }

    // ---------- creación ----------

    @Test
    void create_alComitear_cuentaLaOrden() {
        double antes = creadas();

        crearOrden();

        assertThat(creadas()).isEqualTo(antes + 1);
    }

    @Test
    void create_enUnaTransaccionQueSeRevierte_noLaCuenta() {
        double antes = creadas();

        UUID orderId = tx.execute(estado -> {
            Order orden = crearOrden();
            estado.setRollbackOnly();
            return orden.id();
        });

        assertThat(estadoDe(orderId)).as("la orden no llegó a existir").isNull();
        assertThat(creadas()).isEqualTo(antes);
    }

    // ---------- cierre ----------

    @Test
    void apply_hastaConfirmar_cuentaElCierreSinMotivoYSuDuracion() {
        double antes = terminales("CONFIRMED", MicrometerSagaMetrics.NO_REASON);
        long duracionesAntes = duraciones("confirmed");
        Order orden = crearOrden();

        aplicar.apply(evento(orden, SagaTransition.INVENTORY_RESERVED, InventoryReservedV1.TYPE, null));
        // un paso intermedio no cierra nada
        assertThat(terminales("CONFIRMED", MicrometerSagaMetrics.NO_REASON)).isEqualTo(antes);

        aplicar.apply(evento(orden, SagaTransition.PAYMENT_SUCCEEDED, PaymentSucceededV1.TYPE, null));

        assertThat(terminales("CONFIRMED", MicrometerSagaMetrics.NO_REASON)).isEqualTo(antes + 1);
        // Los cubos del histograma, de los que el dashboard saca el p95, no se ven aquí: el
        // SimpleMeterRegistry de los @SpringBootTest no publica histogramas de percentiles. Los exige
        // MetricsContractIT (e2e-tests) en el scrape real de Prometheus.
        assertThat(duraciones("confirmed")).isEqualTo(duracionesAntes + 1);
    }

    @Test
    void apply_conLaReservaFallida_cuentaLaCancelacionConSuMotivo() {
        double antes = terminales("CANCELLED", "OUT_OF_STOCK");
        long duracionesAntes = duraciones("cancelled");
        Order orden = crearOrden();

        aplicar.apply(evento(
                orden,
                SagaTransition.INVENTORY_RESERVATION_FAILED,
                InventoryReservationFailedV1.TYPE,
                InventoryReservationFailedV1.Reason.OUT_OF_STOCK.name()));

        assertThat(terminales("CANCELLED", "OUT_OF_STOCK")).isEqualTo(antes + 1);
        assertThat(duraciones("cancelled")).isEqualTo(duracionesAntes + 1);
    }

    @Test
    void apply_cierreEnUnaTransaccionQueSeRevierte_noLoCuenta() {
        Order orden = crearOrden();
        aplicar.apply(evento(orden, SagaTransition.INVENTORY_RESERVED, InventoryReservedV1.TYPE, null));
        double antes = terminales("CONFIRMED", MicrometerSagaMetrics.NO_REASON);
        long duracionesAntes = duraciones("confirmed");

        // Lo mismo que pasa cuando el IdempotentHandler, que abre la transacción del consumidor, la
        // revierte: el cierre se deshace y el mensaje se reintentará. Contarlo ahora lo contaría dos veces
        tx.executeWithoutResult(estado -> {
            aplicar.apply(evento(orden, SagaTransition.PAYMENT_SUCCEEDED, PaymentSucceededV1.TYPE, null));
            estado.setRollbackOnly();
        });

        assertThat(estadoDe(orden.id())).isEqualTo("INVENTORY_RESERVED");
        assertThat(terminales("CONFIRMED", MicrometerSagaMetrics.NO_REASON)).isEqualTo(antes);
        assertThat(duraciones("confirmed")).isEqualTo(duracionesAntes);
    }

    // ---------- timeout de saga (ADR-016) ----------

    @Test
    void expire_desdePending_cuentaLaCancelacionPorTimeout() {
        double antes = terminales("CANCELLED", OrderTimedOutV1.REASON);
        Order orden = crearOrden();
        pararDesdeHace(orden, UMBRAL_DEL_TIMEOUT.plusMinutes(1));

        assertThat(timeouts.expire(orden.id(), Instant.now().minus(UMBRAL_DEL_TIMEOUT)))
                .isTrue();

        assertThat(estadoDe(orden.id())).isEqualTo("CANCELLED");
        assertThat(terminales("CANCELLED", OrderTimedOutV1.REASON)).isEqualTo(antes + 1);
    }

    @Test
    void expire_desdeInventoryReserved_noCuentaHastaQueVuelvaElStock() {
        double antes = terminales("CANCELLED", OrderTimedOutV1.REASON);
        Order orden = crearOrden();
        aplicar.apply(evento(orden, SagaTransition.INVENTORY_RESERVED, InventoryReservedV1.TYPE, null));
        pararDesdeHace(orden, UMBRAL_DEL_TIMEOUT.plusMinutes(1));

        timeouts.expire(orden.id(), Instant.now().minus(UMBRAL_DEL_TIMEOUT));

        // COMPENSATING no es terminal: todavía hay stock apartado
        assertThat(estadoDe(orden.id())).isEqualTo("COMPENSATING");
        assertThat(terminales("CANCELLED", OrderTimedOutV1.REASON)).isEqualTo(antes);

        aplicar.apply(
                evento(orden, SagaTransition.INVENTORY_RELEASED, InventoryReleasedV1.TYPE, OrderTimedOutV1.REASON));

        assertThat(terminales("CANCELLED", OrderTimedOutV1.REASON)).isEqualTo(antes + 1);
    }

    // ---------- fixtures ----------

    private Order crearOrden() {
        return crear.create(new CreateOrderCommand(
                UUID.randomUUID(),
                "EUR",
                List.of(new CreateOrderCommand.LineCommand("SKU-METRICS", 1, new BigDecimal("10.00")))));
    }

    private static SagaEventCommand evento(Order orden, SagaTransition transicion, String tipo, String motivo) {
        return new SagaEventCommand(
                tipo,
                orden.id(),
                transicion,
                motivo,
                orden.correlationId(),
                UUID.randomUUID().toString(),
                null,
                "{}");
    }

    /** Retrasa la última transición: así la orden está parada sin esperar el umbral de verdad. */
    private void pararDesdeHace(Order orden, Duration tiempo) {
        jdbc.update(
                "UPDATE orders SET status_changed_at = ? WHERE id = ?",
                Timestamp.from(Instant.now().minus(tiempo)),
                orden.id());
    }

    private String estadoDe(UUID orderId) {
        return jdbc.query("SELECT status FROM orders WHERE id = ?", rs -> rs.next() ? rs.getString(1) : null, orderId);
    }

    // ---------- lectura de las métricas ----------

    private double creadas() {
        // registrada a cero al arrancar: siempre existe
        return meters.get(MicrometerSagaMetrics.METRIC_CREATED).counter().count();
    }

    private double terminales(String status, String reason) {
        Counter contador = meters.find(MicrometerSagaMetrics.METRIC_TERMINAL)
                .tags("status", status, "reason", reason)
                .counter();
        return contador != null ? contador.count() : 0;
    }

    private long duraciones(String outcome) {
        Timer timer = meters.find(MicrometerSagaMetrics.METRIC_SAGA_DURATION)
                .tag("outcome", outcome)
                .timer();
        return timer != null ? timer.count() : 0;
    }
}
