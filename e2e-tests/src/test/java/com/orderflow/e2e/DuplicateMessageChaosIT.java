package com.orderflow.e2e;

import static com.orderflow.e2e.SagaDriver.CONSUMIDOR_DE_LA_SAGA;
import static com.orderflow.e2e.SagaDriver.CONSUMIDOR_DE_PAYMENT;
import static com.orderflow.e2e.SagaDriver.LIMITE_SAGA;
import static com.orderflow.e2e.SagaDriver.contador;
import static com.orderflow.e2e.SagaDriver.leerJson;
import static com.orderflow.e2e.SagaDriver.messageIdDe;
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
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;

import com.fasterxml.jackson.databind.JsonNode;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.topology.OrderflowTopology;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * Caos (docs/PLAN.md §7.3) — el mismo mensaje publicado a mano N veces produce un solo efecto, en
 * cada uno de los servicios que lo consumen.
 *
 * <p>{@code DuplicateDeliveryIT} ya lo prueba dentro de inventario, con un evento fabricado por el
 * test. Aquí se repite lo que de verdad circula: el {@code inventory.reserved.v1} que inventario
 * escribió en su outbox, con su {@code message_id} y sus headers. Es lo que haría el publicador si
 * no le llegara el confirm (at-least-once). Ese evento lo escuchan dos colas, así que cada copia pone
 * a prueba a dos consumidores a la vez: payment, que cobraría otra vez, y la saga, que intentaría
 * mover la orden de nuevo.
 */
@Tag("chaos")
class DuplicateMessageChaosIT {

    private static final int COPIAS = 20;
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
    void laReservaPublicada20VecesConSuMessageId_niCobraNiMueveLaOrdenOtraVez() {
        String sku = saga.sembrarStock(STOCK_INICIAL);
        Map<String, Integer> dlqAntes = saga.profundidadDeLasDlq();
        UUID orderId = saga.crearOrden(sku, CANTIDAD, PRECIO);
        saga.esperarEstado(orderId, "CONFIRMED");
        Map<String, Object> reserva = saga.outboxDeInventory(orderId).stream()
                .filter(fila -> InventoryReservedV1.TYPE.equals(fila.get("event_type")))
                .findFirst()
                .orElseThrow();

        // el delta de duplicados se exige exacto: nada de otro test puede llegar en mitad de la cuenta
        saga.esperarReposo();
        MeterRegistry metricasDePayment = pila.paymentMeters();
        MeterRegistry metricasDeOrder = pila.orderMeters();
        double duplicadosEnPaymentAntes = duplicados(metricasDePayment, CONSUMIDOR_DE_PAYMENT);
        double duplicadosEnLaSagaAntes = duplicados(metricasDeOrder, CONSUMIDOR_DE_LA_SAGA);

        Message copia = comoLaPublicaElOutbox(reserva);
        for (int i = 0; i < COPIAS; i++) {
            pila.rabbit().send(OrderflowTopology.EXCHANGE_EVENTS, InventoryReservedV1.TYPE, copia);
        }

        // El criterio de "ya llegaron todas" es el contador, no una espera fija
        Awaitility.await("las %d copias llegan a payment y a la saga".formatted(COPIAS))
                .atMost(LIMITE_SAGA)
                .pollInterval(Duration.ofMillis(250))
                .until(() -> duplicados(metricasDePayment, CONSUMIDOR_DE_PAYMENT) - duplicadosEnPaymentAntes >= COPIAS
                        && duplicados(metricasDeOrder, CONSUMIDOR_DE_LA_SAGA) - duplicadosEnLaSagaAntes >= COPIAS);

        assertThat(duplicados(metricasDePayment, CONSUMIDOR_DE_PAYMENT) - duplicadosEnPaymentAntes)
                .as("payment descartó las %d copias como duplicadas", COPIAS)
                .isEqualTo(COPIAS);
        assertThat(duplicados(metricasDeOrder, CONSUMIDOR_DE_LA_SAGA) - duplicadosEnLaSagaAntes)
                .as("la saga descartó las %d copias como duplicadas", COPIAS)
                .isEqualTo(COPIAS);

        invariantes.confirmadaConUnSoloEfecto(orderId);
        assertThat(saga.stockDe(sku))
                .containsEntry("available", STOCK_INICIAL - CANTIDAD)
                .containsEntry("reserved", CANTIDAD);
        assertThat(saga.profundidadDeLasDlq())
                .as("un duplicado no es un error: se confirma y no va a la DLQ")
                .isEqualTo(dlqAntes);
    }

    /** El mismo mensaje que arma {@code OutboxPublisher} a partir de la fila. */
    private static Message comoLaPublicaElOutbox(Map<String, Object> fila) {
        MessageProperties propiedades = new MessageProperties();
        propiedades.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        propiedades.setContentEncoding(StandardCharsets.UTF_8.name());
        propiedades.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        propiedades.setMessageId(messageIdDe(fila));
        propiedades.setType(fila.get("event_type").toString());
        JsonNode headers = leerJson(fila.get("headers").toString());
        headers.properties().forEach(header -> {
            if (!"message_id".equals(header.getKey())) {
                propiedades.setHeader(header.getKey(), header.getValue().asText());
            }
        });
        return new Message(fila.get("payload").toString().getBytes(StandardCharsets.UTF_8), propiedades);
    }

    private static double duplicados(MeterRegistry metricas, String consumidor) {
        return contador(
                metricas,
                IdempotentHandler.METRIC_PROCESSED,
                "consumer",
                consumidor,
                "result",
                IdempotentHandler.RESULT_DUPLICATE);
    }
}
