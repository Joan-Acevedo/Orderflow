package com.orderflow.order.infrastructure.metrics;

import java.time.Duration;
import java.util.Arrays;
import java.util.Locale;
import java.util.stream.Stream;

import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import com.orderflow.events.InventoryReservationFailedV1;
import com.orderflow.events.OrderTimedOutV1;
import com.orderflow.events.PaymentFailedV1;
import com.orderflow.order.application.SagaMetrics;
import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.OrderStatus;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * Las métricas de negocio de la saga con Micrometer (docs/PLAN.md §8.2, ADR-021).
 *
 * <p>Todo se registra en el {@code afterCommit} de la transacción en curso: es la misma regla que
 * sigue el {@code IdempotentHandler}. Un contador incrementado dentro de una transacción que luego
 * se revierte no se desincrementa, y la métrica contaría órdenes que nunca existieron o cierres que
 * se reintentarán y se contarían dos veces.
 */
@Component
public class MicrometerSagaMetrics implements SagaMetrics {

    /**
     * Counter, sin etiquetas: órdenes creadas. En Prometheus, {@code orderflow_orders_total}.
     *
     * <p>No se llama {@code orderflow.orders.created}, como decía §8.2: {@code _created} es un sufijo
     * reservado de OpenMetrics (la marca de creación de un contador) y el cliente de Prometheus lo
     * quita. Saldría como {@code orderflow_orders_total} igualmente, y el nombre del código no
     * coincidiría con el del dashboard. Lo detectó MetricsContractIT.
     */
    public static final String METRIC_CREATED = "orderflow.orders";

    /** Counter con {@code status} y {@code reason}. En Prometheus, {@code orderflow_orders_terminal_total}. */
    public static final String METRIC_TERMINAL = "orderflow.orders.terminal";

    /**
     * Timer con {@code outcome}, desde la creación de la orden hasta su estado terminal. Publica el
     * histograma para que Prometheus calcule p50 y p95 sumando réplicas: {@code
     * orderflow_saga_duration_seconds_bucket}.
     */
    public static final String METRIC_SAGA_DURATION = "orderflow.saga.duration";

    /** El {@code reason} de una orden confirmada: Micrometer no admite etiquetas sin valor. */
    public static final String NO_REASON = "none";

    /** Una saga feliz cruza tres servicios y cuatro publicaciones del outbox: no baja de aquí. */
    private static final Duration MIN_EXPECTED = Duration.ofMillis(100);

    /**
     * El timeout (2 min parada en un estado), su barrido (30 s) y una compensación que se reintenta.
     * Lo que pase de aquí cae en el último cubo, y el p95 deja de ser fiable, que es lo que hay que ver.
     */
    private static final Duration MAX_EXPECTED = Duration.ofMinutes(15);

    private final MeterRegistry meters;

    /**
     * Registra a cero, desde el arranque, todas las series que se conocen de antemano (ADR-021). Un
     * contador con etiquetas que nace con su primer suceso no tiene un 0 anterior, y Prometheus no lo
     * ve en {@code rate()} ni en {@code increase()}: la primera cancelación por falta de stock no
     * saldría en el dashboard. Un motivo nuevo que no esté aquí sigue contándose; solo pierde su
     * primer incremento en las tasas.
     */
    public MicrometerSagaMetrics(MeterRegistry meters) {
        this.meters = meters;
        creadas(meters);
        terminales(meters, OrderStatus.CONFIRMED, NO_REASON);
        motivosDeCancelacion().forEach(motivo -> terminales(meters, OrderStatus.CANCELLED, motivo));
        duracion(meters, OrderStatus.CONFIRMED);
        duracion(meters, OrderStatus.CANCELLED);
    }

    /**
     * Los motivos con los que puede cerrarse una orden cancelada, según los contratos de evento: los
     * del inventario, los del pago (llegan con la liberación del stock) y el vencimiento de la saga.
     */
    static Stream<String> motivosDeCancelacion() {
        return Stream.of(
                        Arrays.stream(InventoryReservationFailedV1.Reason.values())
                                .map(Enum::name),
                        Arrays.stream(PaymentFailedV1.Reason.values()).map(Enum::name),
                        Stream.of(OrderTimedOutV1.REASON))
                .flatMap(s -> s);
    }

    @Override
    public void orderCreated(Order order) {
        // Se vuelve a buscar en cada orden, no se guarda: así sobrevive a un registry.clear()
        alComitear(() -> creadas(meters).increment());
    }

    @Override
    public void orderClosed(Order order, String reason) {
        // Se leen ya: después del commit, la orden puede estar en manos de otro hilo
        OrderStatus estado = order.status();
        Duration duracion = Duration.between(order.createdAt(), order.statusChangedAt());
        String motivo = reason != null ? reason : NO_REASON;
        alComitear(() -> {
            terminales(meters, estado, motivo).increment();
            duracion(meters, estado).record(duracion);
        });
    }

    // Estáticos: el constructor los usa antes de terminar y así no se escapa {@code this}

    private static Counter creadas(MeterRegistry meters) {
        return Counter.builder(METRIC_CREATED).description("Órdenes creadas").register(meters);
    }

    private static Counter terminales(MeterRegistry meters, OrderStatus estado, String motivo) {
        return Counter.builder(METRIC_TERMINAL)
                .description("Órdenes que llegaron a un estado terminal")
                .tag("status", estado.name())
                .tag("reason", motivo)
                .register(meters);
    }

    private static Timer duracion(MeterRegistry meters, OrderStatus estado) {
        return Timer.builder(METRIC_SAGA_DURATION)
                .description("Desde que se crea la orden hasta que se confirma o se cancela")
                .tag("outcome", estado.name().toLowerCase(Locale.ROOT))
                .publishPercentileHistogram()
                .minimumExpectedValue(MIN_EXPECTED)
                .maximumExpectedValue(MAX_EXPECTED)
                .register(meters);
    }

    /**
     * Sin transacción activa no hay nada que esperar: lo medido ya está escrito. Los casos de uso
     * que llaman aquí son todos {@code @Transactional}, así que eso solo pasa en un test.
     */
    private static void alComitear(Runnable medicion) {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            medicion.run();
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                medicion.run();
            }
        });
    }
}
