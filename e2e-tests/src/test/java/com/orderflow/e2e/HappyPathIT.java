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
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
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
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.OrderConfirmedV1;
import com.orderflow.events.PaymentSucceededV1;
import com.orderflow.messaging.topology.OrderflowTopology;

/**
 * El flujo feliz completo (tarea 2.7, RNF-03): un POST y la orden llega sola a CONFIRMED
 * atravesando tres servicios que solo se hablan por eventos.
 *
 * <p>Es el único test del repo que prueba el sistema y no una pieza. Los tests por servicio ya
 * cubren cada tramo con eventos publicados a mano; lo que ninguno puede demostrar es que los
 * tramos ENCAJAN: que la routing key que emite inventario es la que tiene enlazada la cola de
 * pagos, que el JSON que serializa un servicio lo deserializa el siguiente, y que el importe
 * viaja intacto desde el POST hasta el gateway. Eso es lo que se rompe al integrar y lo que
 * este test vigila.
 *
 * <p>Se mira por el borde público —{@code GET /api/v1/orders/{id}}— y no por la base de
 * order-service: si la orden está CONFIRMED para quien pregunta por HTTP, está confirmada. A
 * las bases de inventario y pagos sí se baja, porque no exponen API y el efecto hay que
 * comprobarlo en algún sitio.
 */
class HappyPathIT {

    /** RNF-03: la saga completa por debajo de 30 s. No es un margen, es el requisito. */
    private static final Duration LIMITE_SAGA = Duration.ofSeconds(30);

    private static final int STOCK_INICIAL = 25;
    private static final int CANTIDAD = 2;
    private static final BigDecimal PRECIO_UNITARIO = new BigDecimal("21.50");

    /**
     * 43.00 no casa con ninguna regla del simulador (docs/PLAN.md §5.3): no acaba en .13, .99
     * ni .77, ni pasa de 5000. Por eso el gateway autoriza. El importe ES la palanca del
     * desenlace, así que dejarlo elegido al azar convertiría este test en intermitente.
     */
    private static final BigDecimal TOTAL = new BigDecimal("43.00");

    private static TestRestTemplate http;
    private static JdbcTemplate inventoryDb;
    private static JdbcTemplate paymentDb;
    private static JdbcTemplate orderDb;
    private static RabbitAdmin rabbit;

    @BeforeAll
    static void levantarElSistema() {
        OrderflowStack pila = OrderflowStack.levantada();
        http = pila.http();
        orderDb = pila.orderDb();
        inventoryDb = pila.inventoryDb();
        paymentDb = pila.paymentDb();
        rabbit = pila.rabbitAdmin();
    }

    @Test
    void unPostDeOrden_conStockYPagoAutorizado_llegaAConfirmedAtravesandoLosTresServicios() {
        String sku = sembrarStock();
        Map<String, Integer> dlqAntes = profundidadDeLasDlq();

        UUID orderId = crearOrden(sku);

        esperarEstado(orderId, "CONFIRMED");

        assertThat(reservaDe(orderId))
                .as("inventory-service reservó el stock al consumir order.created.v1")
                .containsEntry("status", "RESERVED");
        assertThat(stockDe(sku))
                .as("la reserva descontó de disponible y apartó lo reservado")
                .containsEntry("available", STOCK_INICIAL - CANTIDAD)
                .containsEntry("reserved", CANTIDAD);

        Map<String, Object> cobro = cobroDe(orderId);
        assertThat(cobro).containsEntry("status", "SUCCEEDED");
        assertThat((BigDecimal) cobro.get("amount"))
                .as("el importe llegó intacto del POST al gateway, pasando por inventario")
                .isEqualByComparingTo(TOTAL);

        // Contra la línea base, no contra cero: las colas son durables y compartidas por toda la
        // JVM, y el Sprint 3 traerá tests que mandan mensajes a la DLQ a propósito. Exigir cero
        // haría que este test pasara o fallara según el orden en que JUnit ejecute las clases.
        assertThat(profundidadDeLasDlq())
                .as("ningún mensaje del flujo feliz acabó en una DLQ")
                .isEqualTo(dlqAntes);
    }

    @Test
    void unaOrdenConfirmada_dejaElTimelineCompletoYUnaSolaCorrelacionParaTodaLaSaga() {
        String sku = sembrarStock();

        UUID orderId = crearOrden(sku);
        esperarEstado(orderId, "CONFIRMED");

        JsonNode timeline = timelineDe(orderId);
        assertThat(timeline)
                .as("los dos eventos que mueven la orden, en orden y aplicados: %s", timeline)
                .hasSize(2);
        assertThat(entrada(timeline, 0)).containsExactly(InventoryReservedV1.TYPE, "PENDING", "INVENTORY_RESERVED");
        assertThat(entrada(timeline, 1)).containsExactly(PaymentSucceededV1.TYPE, "INVENTORY_RESERVED", "CONFIRMED");

        // La correlación es el hilo que permite seguir una orden por Jaeger y por el timeline.
        // Cada servicio la copia del evento que consume al que emite (ADR-009); si alguno la
        // perdiera, la saga seguiría funcionando y la traza quedaría partida en tres — un fallo
        // que solo se ve mirando los tres servicios juntos, o sea, aquí.
        String correlacionDeLaOrden =
                orderDb.queryForObject("SELECT correlation_id FROM orders WHERE id = ?", String.class, orderId);
        assertThat(correlaciones(timeline))
                .as("un solo correlationid en toda la saga")
                .containsOnly(correlacionDeLaOrden);

        // El estado terminal produce su evento y el publicador lo saca de verdad: sin esto,
        // "CONFIRMED" sería un estado que nadie fuera de order-service llega a enterarse.
        Awaitility.await("order.confirmed.v1 publicado desde el outbox")
                .atMost(LIMITE_SAGA)
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> assertThat(orderDb.queryForList(
                                "SELECT published_at FROM outbox_event WHERE aggregate_id = ? AND event_type = ?",
                                orderId.toString(),
                                OrderConfirmedV1.TYPE))
                        .singleElement()
                        .extracting(fila -> fila.get("published_at"))
                        .isNotNull());
    }

    /**
     * Esto no prueba OrderFlow: prueba la premisa sobre la que descansan los dos tests de
     * arriba. Si los tres servicios pudieran entrar en la base de los otros, "la orden llegó a
     * CONFIRMED" dejaría de ser evidencia de que los eventos viajaron por el broker, y el e2e
     * pasaría en verde con el invariante 5 roto. Una línea que impide que la afirmación del
     * javadoc de {@link OrderflowStack} se pudra en silencio.
     */
    @Test
    void cadaServicio_soloPuedeConectarseASuPropiaBase() {
        assertThat(puedeConectarse(inventoryDb, "e2e_payment")).isFalse();
        assertThat(puedeConectarse(paymentDb, "e2e_order")).isFalse();
        assertThat(puedeConectarse(orderDb, "e2e_inventory")).isFalse();
        // Y el control positivo: si nadie pudiera conectarse a nada, lo de arriba pasaría igual
        // y no querría decir nada.
        assertThat(puedeConectarse(orderDb, "e2e_order")).isTrue();
    }

    private static boolean puedeConectarse(JdbcTemplate comoElServicio, String base) {
        return Boolean.TRUE.equals(comoElServicio.queryForObject(
                "SELECT has_database_privilege(current_user, ?, 'CONNECT')", Boolean.class, base));
    }

    // ---------- fixtures ----------

    /**
     * Cada test siembra SU sku. El seed de demo (V4 de inventory-service) existe para que un
     * {@code docker compose up} tenga qué reservar, no para que los tests dependan de él: dos
     * tests sobre el mismo sku se pisarían las cuentas de stock.
     */
    private static String sembrarStock() {
        String sku = "SKU-E2E-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        inventoryDb.update("INSERT INTO stock_item (sku, available, reserved) VALUES (?, ?, 0)", sku, STOCK_INICIAL);
        return sku;
    }

    private static UUID crearOrden(String sku) {
        HttpHeaders cabeceras = new HttpHeaders();
        cabeceras.add("Idempotency-Key", UUID.randomUUID().toString());
        Map<String, Object> cuerpo = Map.of(
                "customerId", UUID.randomUUID().toString(),
                "currency", "EUR",
                "lines", List.of(Map.of("sku", sku, "qty", CANTIDAD, "unitPrice", PRECIO_UNITARIO)));

        ResponseEntity<String> respuesta =
                http.exchange("/api/v1/orders", HttpMethod.POST, new HttpEntity<>(cuerpo, cabeceras), String.class);

        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        JsonNode creada = leerJson(respuesta.getBody());
        // El cliente recibe PENDING y se va: lo que venga después no lo espera nadie.
        assertThat(creada.get("status").asText()).isEqualTo("PENDING");
        assertThat(new BigDecimal(creada.get("totalAmount").asText())).isEqualByComparingTo(TOTAL);
        return UUID.fromString(creada.get("id").asText());
    }

    // ---------- consultas ----------

    private static void esperarEstado(UUID orderId, String esperado) {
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

    private static String estadoDe(UUID orderId) {
        ResponseEntity<String> respuesta = http.getForEntity("/api/v1/orders/{id}", String.class, orderId);
        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.OK);
        return leerJson(respuesta.getBody()).get("status").asText();
    }

    private static JsonNode timelineDe(UUID orderId) {
        ResponseEntity<String> respuesta = http.getForEntity("/api/v1/orders/{id}/events", String.class, orderId);
        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.OK);
        return leerJson(respuesta.getBody());
    }

    /** Tipo, estado de partida y estado de llegada de una línea aplicada del timeline. */
    private static List<String> entrada(JsonNode timeline, int indice) {
        JsonNode linea = timeline.get(indice);
        assertThat(linea.get("outcome").asText()).isEqualTo("APPLIED");
        return List.of(
                linea.get("eventType").asText(),
                linea.get("fromStatus").asText(),
                linea.get("toStatus").asText());
    }

    private static List<String> correlaciones(JsonNode timeline) {
        return timeline.findValues("correlationid").stream()
                .map(JsonNode::asText)
                .toList();
    }

    private static Map<String, Object> reservaDe(UUID orderId) {
        return inventoryDb.queryForMap("SELECT status FROM stock_reservation WHERE order_id = ?", orderId);
    }

    private static Map<String, Object> stockDe(String sku) {
        return inventoryDb.queryForMap("SELECT available, reserved FROM stock_item WHERE sku = ?", sku);
    }

    private static Map<String, Object> cobroDe(UUID orderId) {
        return paymentDb.queryForMap("SELECT status, amount FROM payment WHERE order_id = ?", orderId);
    }

    /** Cuántos mensajes hay en la DLQ de cada cola de trabajo, por nombre de cola. */
    private static Map<String, Integer> profundidadDeLasDlq() {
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

    private static JsonNode leerJson(String json) {
        try {
            return EventJson.mapper().readTree(json);
        } catch (JacksonException e) {
            throw new AssertionError("JSON ilegible: " + json, e);
        }
    }
}
