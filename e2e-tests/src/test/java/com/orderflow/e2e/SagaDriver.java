package com.orderflow.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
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
import com.orderflow.testing.MailpitProbe;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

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

    /**
     * Cuánto puede tardar la pila en terminar las sagas después de que vuelva lo que se cayó
     * (ADR-018). Corre con la configuración de producción y no con una recortada.
     *
     * <ul>
     *   <li>El publicador del outbox espera {@code 2^intentos} s entre intentos fallidos. Con el
     *       broker caído medio minuto, una fila puede volver a intentarse hasta un minuto después.
     *   <li>Un consumidor que pierde la conexión la recupera cada 5 s.
     *   <li>Un fallo transitorio va al primer escalón (5 s) y, si vuelve a fallar, al segundo (30 s).
     * </ul>
     *
     * No es el plazo de RNF-03: ese mide una saga sin fallos. Este mide la recuperación.
     */
    static final Duration LIMITE_RECUPERACION = Duration.ofMinutes(3);

    /**
     * Cómo se llaman los consumidores en {@code processed_message} y en las métricas. Las constantes
     * de los listeners son privadas del paquete del servicio; si cambiaran, los contadores de la
     * suite de caos se quedarían en cero y sus aserciones de "un duplicado" fallarían.
     */
    static final String CONSUMIDOR_DE_PAYMENT = "payment.inventory-reserved";

    static final String CONSUMIDOR_DE_LA_SAGA = "order.saga";

    /** Las colas de trabajo de la pila, todas con consumidor desde que notification-service entró (4.4). */
    private static final List<String> COLAS_DE_TRABAJO = List.of(
            OrderflowTopology.QUEUE_ORDER_SAGA,
            OrderflowTopology.QUEUE_INVENTORY_ORDER_CREATED,
            OrderflowTopology.QUEUE_PAYMENT_INVENTORY_RESERVED,
            OrderflowTopology.QUEUE_NOTIFICATION_ORDER);

    private final OrderflowStack pila;
    private final TestRestTemplate http;
    private final JdbcTemplate orderDb;
    private final JdbcTemplate inventoryDb;
    private final RabbitAdmin rabbit;

    SagaDriver(OrderflowStack pila) {
        this.pila = pila;
        this.http = pila.http();
        this.orderDb = pila.orderDb();
        this.inventoryDb = pila.inventoryDb();
        // La de pagos no se guarda: la saga estancada reinicia payment-service, y el pool del
        // contexto anterior queda cerrado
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
        esperarEstado(orderId, esperado, LIMITE_SAGA);
    }

    void esperarEstado(UUID orderId, String esperado, Duration limite) {
        try {
            Awaitility.await("la orden " + orderId + " llega a " + esperado)
                    .atMost(limite)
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

    /**
     * Espera a que notification-service haya avisado de los hitos de la orden, y solo de esos (RF-13,
     * ADR-022). Un aviso repetido o de más también hace fallar la espera. Devuelve el texto de cada
     * aviso por su asunto.
     */
    Map<String, String> esperarAvisos(UUID orderId, String... hitos) {
        MailpitProbe buzon = pila.mailpit();
        List<String> asuntos = Arrays.stream(hitos)
                .map(hito -> "Order " + orderId + " " + hito)
                .toList();
        Awaitility.await("los avisos " + asuntos)
                .atMost(LIMITE_SAGA)
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> assertThat(buzon.messagesAbout(orderId))
                        .extracting(email -> email.path("Subject").asText())
                        .containsExactlyInAnyOrderElementsOf(asuntos));
        Map<String, String> avisos = new LinkedHashMap<>();
        for (JsonNode email : buzon.messagesAbout(orderId)) {
            avisos.put(
                    email.path("Subject").asText(),
                    buzon.textOf(email.path("ID").asText()));
        }
        return avisos;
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
        return pila.paymentDb()
                .queryForMap("SELECT status, amount, failure_reason FROM payment WHERE order_id = ?", orderId);
    }

    // ---------- consultas de la suite de caos ----------
    // Devuelven listas y no una fila: lo que se comprueba bajo caos es justo que no haya dos.

    List<Map<String, Object>> reservasDe(UUID orderId) {
        return inventoryDb.queryForList("SELECT status FROM stock_reservation WHERE order_id = ?", orderId);
    }

    /** Cada cobro con la devolución que tenga, si la tiene. */
    List<Map<String, Object>> cobrosDe(UUID orderId) {
        return pila.paymentDb()
                .queryForList(
                        "SELECT p.status, r.id AS refund_id FROM payment p "
                                + "LEFT JOIN refund r ON r.payment_id = p.id WHERE p.order_id = ?",
                        orderId);
    }

    /**
     * Lo que cada servicio escribió en su outbox para la orden. Van ordenadas por {@code created_at},
     * que es la hora de <b>inicio</b> de su transacción: dos transacciones que se solapan pueden
     * quedar al revés de como comitearon. Solo es el orden real si una empezó después de que la otra
     * terminara.
     */
    List<Map<String, Object>> outboxDeOrder(UUID orderId) {
        return outboxDe(orderDb, orderId);
    }

    List<Map<String, Object>> outboxDeInventory(UUID orderId) {
        return outboxDe(inventoryDb, orderId);
    }

    List<Map<String, Object>> outboxDePayment(UUID orderId) {
        return outboxDe(pila.paymentDb(), orderId);
    }

    /** El {@code message_id} con el que salió un evento: es la clave de deduplicación. */
    static String messageIdDe(Map<String, Object> filaDeOutbox) {
        return leerJson(filaDeOutbox.get("headers").toString())
                .get("message_id")
                .asText();
    }

    boolean paymentProceso(String messageId) {
        Integer marcas = pila.paymentDb()
                .queryForObject(
                        "SELECT count(*) FROM processed_message WHERE consumer_name = ? AND message_id = ?",
                        Integer.class,
                        CONSUMIDOR_DE_PAYMENT,
                        messageId);
        return marcas != null && marcas == 1;
    }

    boolean paymentTieneLapida(UUID orderId) {
        Integer lapidas = pila.paymentDb()
                .queryForObject("SELECT count(*) FROM timed_out_order WHERE order_id = ?", Integer.class, orderId);
        return lapidas != null && lapidas == 1;
    }

    /**
     * Hace que la última transición de la orden parezca de hace {@code tiempo}, como en
     * {@code SagaTimeoutIT}: no se esperan los 2 min del umbral. Con la hora de la JVM, que es con
     * la que el job calcula el corte.
     */
    void retrasarUltimaTransicion(UUID orderId, Duration tiempo) {
        orderDb.update(
                "UPDATE orders SET status_changed_at = ? WHERE id = ?",
                Timestamp.from(Instant.now().minus(tiempo)),
                orderId);
    }

    /**
     * Espera a que no quede nada en vuelo: ningún evento sin publicar en los tres outbox y las colas
     * de trabajo y de retry vacías durante un segundo seguido. Lo usan los tests que cuentan
     * duplicados o fallos con un delta exacto. Un mensaje que dejó otro test y llega en mitad de la
     * cuenta sumaría uno sin que el sistema haya hecho nada mal.
     *
     * <p>El conteo de una cola solo ve lo que espera, no lo que un consumidor tiene entre manos. Por
     * eso el reposo tiene que durar: un mensaje en proceso termina dentro de ese segundo.
     */
    void esperarReposo() {
        List<String> colas = new ArrayList<>();
        for (String cola : COLAS_DE_TRABAJO) {
            colas.add(cola);
            pila.escalonesDeRetry().forEach(ttl -> colas.add(OrderflowTopology.retryQueueOf(cola, ttl)));
        }
        Awaitility.await("la pila se queda sin nada en vuelo")
                .atMost(LIMITE_RECUPERACION)
                .during(Duration.ofSeconds(1))
                .pollInterval(Duration.ofMillis(200))
                .until(() -> pendientesEnLosOutbox() == 0 && colas.stream().allMatch(cola -> mensajesEn(cola) == 0));
    }

    private int pendientesEnLosOutbox() {
        int pendientes = 0;
        for (JdbcTemplate db : List.of(orderDb, inventoryDb, pila.paymentDb())) {
            Integer filas =
                    db.queryForObject("SELECT count(*) FROM outbox_event WHERE published_at IS NULL", Integer.class);
            pendientes += filas != null ? filas : 0;
        }
        return pendientes;
    }

    int mensajesEn(String cola) {
        QueueInformation info = rabbit.getQueueInfo(cola);
        assertThat(info).as("la cola %s no existe", cola).isNotNull();
        return info.getMessageCount();
    }

    /** Suma los contadores que casan: sin etiqueta {@code tier}, por ejemplo, cuenta todos los escalones. */
    static double contador(MeterRegistry meters, String nombre, String... etiquetas) {
        return meters.find(nombre).tags(etiquetas).counters().stream()
                .mapToDouble(Counter::count)
                .sum();
    }

    /** Cuántos mensajes hay en la DLQ de cada cola de trabajo, por nombre de cola. */
    Map<String, Integer> profundidadDeLasDlq() {
        Map<String, Integer> profundidad = new LinkedHashMap<>();
        for (String cola : COLAS_DE_TRABAJO) {
            String dlq = OrderflowTopology.deadLetterQueueOf(cola);
            QueueInformation info = rabbit.getQueueInfo(dlq);
            assertThat(info)
                    .as("la DLQ %s no existe: la topología no se declaró", dlq)
                    .isNotNull();
            profundidad.put(dlq, info.getMessageCount());
        }
        return profundidad;
    }

    private static List<Map<String, Object>> outboxDe(JdbcTemplate db, UUID orderId) {
        return db.queryForList(
                "SELECT event_type, payload::text AS payload, headers::text AS headers, published_at "
                        + "FROM outbox_event WHERE aggregate_id = ? ORDER BY created_at, id",
                orderId.toString());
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
