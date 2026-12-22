package com.orderflow.e2e;

import static com.orderflow.e2e.SagaDriver.CONSUMIDOR_DE_PAYMENT;
import static com.orderflow.e2e.SagaDriver.LIMITE_SAGA;
import static com.orderflow.e2e.SagaDriver.contador;
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.orderflow.e2e.CaidaAntesDelAck.Entrega;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.messaging.idempotency.IdempotentHandler;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * Caos (docs/PLAN.md §7.3) — payment-service cobra, comitea y muere antes de confirmar el mensaje.
 * El broker se lo vuelve a entregar y no se cobra dos veces.
 *
 * <p>Es la ventana que justifica la idempotencia del consumidor (invariante 2). El ack manual
 * garantiza que el mensaje no se pierde, a costa de que pueda llegar dos veces. Aquí llega dos veces
 * de verdad: el broker lo reentrega marcado {@code redelivered} porque su canal se cerró sin ack, no
 * porque el código lo mande a un escalón de retry. Cómo se provoca la muerte en ese punto exacto, y
 * qué no reproduce, está en {@link CaidaAntesDelAck} y en ADR-018.
 *
 * <p>La reentrega la para {@code processed_message} y no la segunda línea de defensa del cobro (que
 * ya exista un {@code payment} para la orden). Lo distingue el contador de duplicados del
 * {@code IdempotentHandler}: la segunda línea haría ack sin contarlo como duplicado.
 */
@Tag("chaos")
class ConsumerCrashChaosIT {

    private static final int STOCK_INICIAL = 10;
    private static final int CANTIDAD = 1;
    private static final BigDecimal PRECIO = new BigDecimal("21.50");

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
    void paymentMuereTrasCobrarYAntesDelAck_laReentregaSeDescartaComoDuplicadaYSeCobraUnaVez() {
        String sku = saga.sembrarStock(STOCK_INICIAL);
        // el delta de duplicados se exige exacto: nada de otro test puede llegar en mitad de la cuenta
        saga.esperarReposo();
        Map<String, Integer> dlqAntes = saga.profundidadDeLasDlq();
        MeterRegistry metricas = pila.paymentMeters();
        double duplicadosAntes = duplicados(metricas);
        CaidaAntesDelAck caida = pila.caidaAntesDelAck();
        // Se arma antes de crear la orden y se apunta por el sku, que viaja en las líneas de la
        // reserva: armarlo después, por el orderId, sería una carrera con el propio cobro
        caida.armar(
                CONSUMIDOR_DE_PAYMENT,
                mensaje -> InventoryReservedV1.TYPE.equals(
                                mensaje.getMessageProperties().getType())
                        && new String(mensaje.getBody(), StandardCharsets.UTF_8).contains(sku));

        UUID orderId = saga.crearOrden(sku, CANTIDAD, PRECIO);
        saga.esperarEstado(orderId, "CONFIRMED");

        String reserva = caida.mensajeCaido()
                .orElseThrow(() -> new AssertionError(
                        "El interceptor no llegó a tragarse ningún ack: la orden se confirmó sin que muriera "
                                + "nadie y el test no probó nada"));
        // CONFIRMED puede llegar antes que la reentrega: el cobro ya había comiteado su evento
        Awaitility.await("el broker reentrega la reserva y payment la descarta como duplicada")
                .atMost(LIMITE_SAGA)
                .pollInterval(Duration.ofMillis(250))
                .until(() -> duplicados(metricas) - duplicadosAntes >= 1);

        assertThat(caida.entregasDe(CONSUMIDOR_DE_PAYMENT, reserva))
                .as("primero la entrega que murió sin ack; después, la misma, reentregada por el broker")
                .extracting(Entrega::redelivered)
                .containsExactly(false, true);
        assertThat(duplicados(metricas) - duplicadosAntes)
                .as("una reentrega, un duplicado")
                .isEqualTo(1);

        invariantes.confirmadaConUnSoloEfecto(orderId);
        assertThat(saga.stockDe(sku))
                .containsEntry("available", STOCK_INICIAL - CANTIDAD)
                .containsEntry("reserved", CANTIDAD);
        assertThat(saga.profundidadDeLasDlq())
                .as("un duplicado se confirma, no va a la DLQ")
                .isEqualTo(dlqAntes);
    }

    private static double duplicados(MeterRegistry metricas) {
        return contador(
                metricas,
                IdempotentHandler.METRIC_PROCESSED,
                "consumer",
                CONSUMIDOR_DE_PAYMENT,
                "result",
                IdempotentHandler.RESULT_DUPLICATE);
    }
}
