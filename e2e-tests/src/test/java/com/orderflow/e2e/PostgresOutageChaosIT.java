package com.orderflow.e2e;

import static com.orderflow.e2e.SagaDriver.CONSUMIDOR_DE_PAYMENT;
import static com.orderflow.e2e.SagaDriver.LIMITE_RECUPERACION;
import static com.orderflow.e2e.SagaDriver.contador;
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.testing.ContainerLifecycle;
import com.orderflow.testing.SharedContainers;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * Caos (docs/PLAN.md §7.3) · RNF-01 — Postgres se cae y no se pierde nada: lo pendiente sigue
 * pendiente y sale cuando vuelve.
 *
 * <p>Una sola instancia aloja las tres bases (ADR-007), así que es una caída global: los tres
 * servicios pierden la suya a la vez. Se prueba por los dos lados que tocan la base fuera de una
 * petición HTTP:
 *
 * <ul>
 *   <li><b>El publicador del outbox.</b> Hay eventos pendientes, el broker está arriba y el
 *       publicador intenta leer el lote con la base caída. Ni los pierde ni los da por publicados:
 *       salen cuando la base vuelve.
 *   <li><b>Los consumidores.</b> Sin base no hay transacción. El fallo es transitorio (ADR-010), el
 *       mensaje espera en un escalón de retry y se procesa cuando la base vuelve.
 * </ul>
 *
 * <p>Lo que <b>no</b> se alcanza de forma determinista es que la base caiga entre el envío de un
 * evento y el {@code UPDATE} de su {@code published_at}. Si pasa, la transacción del lote se revierte,
 * la fila sigue pendiente y el evento sale dos veces: un duplicado que absorbe la idempotencia
 * (ADR-002). Su equivalente con el broker, un envío sin confirm, sí puede darse en
 * {@code BrokerRestartChaosIT}.
 *
 * <p>Los dos tests esperan a ver el fallo antes de levantar la base. Hikari no falla enseguida: deja
 * esperando la petición de conexión hasta su {@code connectionTimeout}. Si la base volviera antes,
 * nadie habría llegado a chocar con ella, y el test pasaría igual con o sin caída.
 */
@Tag("chaos")
class PostgresOutageChaosIT {

    private static final int ORDENES = 3;
    private static final int CANTIDAD = 2;
    private static final int STOCK_INICIAL = ORDENES * CANTIDAD + 10;
    private static final BigDecimal PRECIO = new BigDecimal("21.50");

    /**
     * Sin base, Hikari no falla enseguida: espera una conexión durante su {@code connectionTimeout}
     * (30 s por defecto) y después lanza. Este plazo deja margen sobre esos 30 s.
     */
    private static final Duration PRIMER_FALLO = Duration.ofSeconds(90);

    /** La cuenta Micrometer de Hikari: peticiones de conexión que agotaron el {@code connectionTimeout}. */
    private static final String ESPERAS_DE_CONEXION_AGOTADAS = "hikaricp.connections.timeout";

    private static OrderflowStack pila;
    private static SagaDriver saga;
    private static Invariantes invariantes;

    @BeforeAll
    static void levantarElSistema() {
        pila = OrderflowStack.levantada();
        saga = new SagaDriver(pila);
        invariantes = new Invariantes(saga);
    }

    @AfterEach
    void restaurarLaPila() {
        pila.restaurar();
    }

    @Test
    void losEventosPendientes_cuandoCaePostgres_noSePierdenYSalenAlVolver() {
        String sku = saga.sembrarStock(STOCK_INICIAL);
        Map<String, Integer> dlqAntes = saga.profundidadDeLasDlq();

        // Con el broker parado, el order.created.v1 de cada orden se queda en el outbox. Así hay
        // eventos pendientes seguro cuando la base cae, sin depender de cuándo pase el publicador
        ContainerLifecycle.stop(SharedContainers.RABBITMQ);
        List<UUID> ordenes = crearOrdenes(sku);
        for (UUID orderId : ordenes) {
            assertThat(saga.outboxDeOrder(orderId))
                    .singleElement()
                    .satisfies(fila -> assertThat(fila.get("published_at")).isNull());
        }

        MeterRegistry metricas = pila.orderMeters();
        assertThat(metricas.find(ESPERAS_DE_CONEXION_AGOTADAS).counter())
                .as("actuator publica las métricas del pool de Hikari de order-service")
                .isNotNull();
        double agotadasAntes = contador(metricas, ESPERAS_DE_CONEXION_AGOTADAS);

        ContainerLifecycle.stop(SharedContainers.POSTGRES);
        // El broker vuelve y la base no: el publicador tiene adónde publicar pero no puede leer qué
        ContainerLifecycle.start(SharedContainers.RABBITMQ);

        // La prueba de que order-service intentó leer su outbox con la base caída. Además del
        // publicador, que pasa cada 200 ms, solo el job de timeout (cada 30 s) toca la base fuera
        // de una petición, así que la primera espera agotada es casi siempre la del publicador
        Awaitility.await("order-service agota una espera de conexión contra la base caída")
                .atMost(PRIMER_FALLO)
                .pollInterval(Duration.ofMillis(500))
                .until(() -> contador(metricas, ESPERAS_DE_CONEXION_AGOTADAS) > agotadasAntes);
        ContainerLifecycle.start(SharedContainers.POSTGRES);

        ordenes.forEach(orderId -> saga.esperarEstado(orderId, "CONFIRMED", LIMITE_RECUPERACION));
        ordenes.forEach(invariantes::confirmadaConUnSoloEfecto);
        assertThat(saga.stockDe(sku))
                .containsEntry("available", STOCK_INICIAL - ORDENES * CANTIDAD)
                .containsEntry("reserved", ORDENES * CANTIDAD);
        assertThat(saga.profundidadDeLasDlq()).isEqualTo(dlqAntes);
    }

    @Test
    void losConsumidores_conPostgresCaido_fallanComoTransitorioYAlVolverCobranUnaSolaVez() {
        String sku = saga.sembrarStock(STOCK_INICIAL);
        Map<String, Integer> dlqAntes = saga.profundidadDeLasDlq();

        // Payment sin consumir: cada cobro se queda esperando en su cola con la orden reservada
        pila.pausarConsumoDePayment();
        List<UUID> ordenes = crearOrdenes(sku);
        ordenes.forEach(orderId -> saga.esperarEstado(orderId, "INVENTORY_RESERVED"));
        assertThat(saga.mensajesEn(OrderflowTopology.QUEUE_PAYMENT_INVENTORY_RESERVED))
                .as("los cobros esperan en la cola de payment")
                .isGreaterThanOrEqualTo(ORDENES);
        MeterRegistry metricas = pila.paymentMeters();
        double transitoriosAntes = transitorios(metricas);

        ContainerLifecycle.stop(SharedContainers.POSTGRES);
        pila.reanudarConsumoDePayment();

        // La prueba de que el consumidor llegó a tocar la base caída. Sin esperarla, Postgres podría
        // volver antes de que nadie lo intentara y el test pasaría sin haber probado nada
        Awaitility.await("payment-service clasifica como transitorio el fallo de la base caída")
                .atMost(PRIMER_FALLO)
                .pollInterval(Duration.ofMillis(500))
                .until(() -> transitorios(metricas) > transitoriosAntes);

        ContainerLifecycle.start(SharedContainers.POSTGRES);

        ordenes.forEach(orderId -> saga.esperarEstado(orderId, "CONFIRMED", LIMITE_RECUPERACION));
        ordenes.forEach(invariantes::confirmadaConUnSoloEfecto);
        assertThat(saga.stockDe(sku))
                .containsEntry("available", STOCK_INICIAL - ORDENES * CANTIDAD)
                .containsEntry("reserved", ORDENES * CANTIDAD);
        assertThat(saga.profundidadDeLasDlq())
                .as("una base caída es transitoria: el mensaje espera en un escalón, no en la DLQ")
                .isEqualTo(dlqAntes);
    }

    private static double transitorios(MeterRegistry metricas) {
        return contador(
                metricas,
                ManualAckDispatcher.METRIC_FAILURES,
                "consumer",
                CONSUMIDOR_DE_PAYMENT,
                "kind",
                ManualAckDispatcher.KIND_TRANSIENT);
    }

    private static List<UUID> crearOrdenes(String sku) {
        List<UUID> creadas = new ArrayList<>();
        for (int i = 0; i < ORDENES; i++) {
            creadas.add(saga.crearOrden(sku, CANTIDAD, PRECIO));
        }
        return creadas;
    }
}
