package com.orderflow.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.awaitility.Awaitility;
import org.awaitility.core.ConditionTimeoutException;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.JsonNode;
import com.orderflow.events.EventJson;
import com.orderflow.messaging.topology.OrderflowTopology;

/**
 * Lo que hace un test e2e con la pila levantada: sembrar stock, crear una orden por HTTP, esperar
 * a que la saga la mueva y mirar el resultado en cada servicio. Lo comparten el flujo feliz y la
 * compensación.
 *
 * <p>El estado de la orden se mira por el borde público, {@code GET /api/v1/orders/{id}}, y no por
 * la base de order-service: si quien pregunta por HTTP ve la orden en un estado, la orden está en
 * ese estado. A las bases de inventario y pagos sí se baja, porque no exponen API y el efecto hay
 * que comprobarlo en algún sitio.
 */
final class SagaDriver {

    /** RNF-03: la saga completa por debajo de 30 s. No es un margen, es el requisito. */
    static final Duration LIMITE_SAGA = Duration.ofSeconds(30);

    private final TestRestTemplate http;
    private final JdbcTemplate orderDb;
    private final JdbcTemplate inventoryDb;
    private final JdbcTemplate paymentDb;
    private final RabbitAdmin rabbit;

    SagaDriver(OrderflowStack pila) {
        this.http = pila.http();
        this.orderDb = pila.orderDb();
        this.inventoryDb = pila.inventoryDb();
        this.paymentDb = pila.paymentDb();
        this.rabbit = pila.rabbitAdmin();
    }

    // ---------- fixtures ----------

    /**
     * Cada test siembra SU sku. El seed de demo (V4 de inventory-service) existe para que un
     * {@code docker compose up} tenga qué reservar, no para que los tests dependan de él: dos
     * tests sobre el mismo sku se pisarían las cuentas de stock.
     */
    String sembrarStock(int disponible) {
        String sku = "SKU-E2E-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        inventoryDb.update("INSERT INTO stock_item (sku, available, reserved) VALUES (?, ?, 0)", sku, disponible);
        return sku;
    }

    /**
     * Crea la orden por HTTP y devuelve su id. El total ({@code qty × unitPrice}) decide el
     * desenlace del cobro, porque el simulador de gateway evalúa sus reglas por importe
     * (docs/PLAN.md §5.3). Cada test elige su precio por eso: dejarlo al azar haría intermitente
     * el resultado.
     */
    UUID crearOrden(String sku, int qty, BigDecimal unitPrice) {
        HttpHeaders cabeceras = new HttpHeaders();
        cabeceras.add("Idempotency-Key", UUID.randomUUID().toString());
        Map<String, Object> cuerpo = Map.of(
                "customerId", UUID.randomUUID().toString(),
                "currency", "EUR",
                "lines", List.of(Map.of("sku", sku, "qty", qty, "unitPrice", unitPrice)));

        ResponseEntity<String> respuesta =
                http.exchange("/api/v1/orders", HttpMethod.POST, new HttpEntity<>(cuerpo, cabeceras), String.class);

        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        JsonNode creada = leerJson(respuesta.getBody());
        // El cliente recibe PENDING y se va: lo que venga después no lo espera nadie.
        assertThat(creada.get("status").asText()).isEqualTo("PENDING");
        assertThat(new BigDecimal(creada.get("totalAmount").asText()))
                .isEqualByComparingTo(unitPrice.multiply(BigDecimal.valueOf(qty)));
        return UUID.fromString(creada.get("id").asText());
    }

    // ---------- esperas ----------

    void esperarEstado(UUID orderId, String esperado) {
        try {
            Awaitility.await("la orden " + orderId + " llega a " + esperado)
                    .atMost(LIMITE_SAGA)
                    .pollInterval(Duration.ofMillis(250))
                    .until(() -> esperado.equals(estadoDe(orderId)));
        } catch (ConditionTimeoutException agotado) {
            // El timeline se consulta AQUÍ y no dentro del `.as(...)` de un untilAsserted, que
            // se evaluaría en cada poll. Saber dónde se quedó la saga vale más que un "esperaba
            // CONFIRMED" a secas: dice qué evento llegó y cuál no.
            throw new AssertionError(
                    "La orden %s se quedó en %s esperando %s. Timeline: %s"
                            .formatted(orderId, estadoDe(orderId), esperado, timelineDe(orderId)),
                    agotado);
        }
    }

    /**
     * Espera a que el publicador saque del outbox de order-service el evento de la orden y devuelve
     * el sobre. Sin esto, un estado terminal sería algo de lo que nadie fuera de order-service
     * llega a enterarse.
     */
    JsonNode esperarPublicado(UUID orderId, String eventType) {
        Awaitility.await(eventType + " publicado desde el outbox")
                .atMost(LIMITE_SAGA)
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> assertThat(filasDeOutbox(orderId, eventType))
                        .singleElement()
                        .extracting(fila -> fila.get("published_at"))
                        .isNotNull());
        return leerJson(filasDeOutbox(orderId, eventType).get(0).get("payload").toString());
    }

    // ---------- consultas ----------

    String estadoDe(UUID orderId) {
        ResponseEntity<String> respuesta = http.getForEntity("/api/v1/orders/{id}", String.class, orderId);
        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.OK);
        return leerJson(respuesta.getBody()).get("status").asText();
    }

    JsonNode timelineDe(UUID orderId) {
        ResponseEntity<String> respuesta = http.getForEntity("/api/v1/orders/{id}/events", String.class, orderId);
        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.OK);
        return leerJson(respuesta.getBody());
    }

    /** Tipo, estado de partida y estado de llegada de una línea aplicada del timeline. */
    static List<String> entrada(JsonNode timeline, int indice) {
        JsonNode linea = timeline.get(indice);
        assertThat(linea.get("outcome").asText()).isEqualTo("APPLIED");
        return List.of(
                linea.get("eventType").asText(),
                linea.get("fromStatus").asText(),
                linea.get("toStatus").asText());
    }

    static List<String> correlaciones(JsonNode timeline) {
        return timeline.findValues("correlationid").stream()
                .map(JsonNode::asText)
                .toList();
    }

    String correlacionDe(UUID orderId) {
        return orderDb.queryForObject("SELECT correlation_id FROM orders WHERE id = ?", String.class, orderId);
    }

    Map<String, Object> reservaDe(UUID orderId) {
        return inventoryDb.queryForMap("SELECT status FROM stock_reservation WHERE order_id = ?", orderId);
    }

    Map<String, Object> stockDe(String sku) {
        return inventoryDb.queryForMap("SELECT available, reserved FROM stock_item WHERE sku = ?", sku);
    }

    Map<String, Object> cobroDe(UUID orderId) {
        return paymentDb.queryForMap("SELECT status, amount, failure_reason FROM payment WHERE order_id = ?", orderId);
    }

    /** Cuántos mensajes hay en la DLQ de cada cola de trabajo, por nombre de cola. */
    Map<String, Integer> profundidadDeLasDlq() {
        Map<String, Integer> profundidad = new LinkedHashMap<>();
        for (String cola : List.of(
                OrderflowTopology.QUEUE_ORDER_SAGA,
                OrderflowTopology.QUEUE_INVENTORY_ORDER_CREATED,
                OrderflowTopology.QUEUE_PAYMENT_INVENTORY_RESERVED)) {
            String dlq = OrderflowTopology.deadLetterQueueOf(cola);
            QueueInformation info = rabbit.getQueueInfo(dlq);
            assertThat(info)
                    .as("la DLQ %s no existe: la topología no se declaró", dlq)
                    .isNotNull();
            profundidad.put(dlq, info.getMessageCount());
        }
        return profundidad;
    }

    private List<Map<String, Object>> filasDeOutbox(UUID orderId, String eventType) {
        return orderDb.queryForList(
                "SELECT payload::text AS payload, published_at FROM outbox_event "
                        + "WHERE aggregate_id = ? AND event_type = ?",
                orderId.toString(),
                eventType);
    }

    static JsonNode leerJson(String json) {
        try {
            return EventJson.mapper().readTree(json);
        } catch (JacksonException e) {
            throw new AssertionError("JSON ilegible: " + json, e);
        }
    }
}
