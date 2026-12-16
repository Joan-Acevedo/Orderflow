package com.orderflow.order.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestConstructor;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.JsonNode;
import com.orderflow.events.EventData;
import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.InventoryReservationFailedV1;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.OrderCancelledV1;
import com.orderflow.events.OrderConfirmedV1;
import com.orderflow.events.PaymentFailedV1;
import com.orderflow.events.PaymentSucceededV1;
import com.orderflow.events.Ulid;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.testing.AbstractIntegrationTest;
import com.orderflow.testing.AmqpProbe;
import com.orderflow.testing.OutboxProbe;

/**
 * RF-12: la orden agrega su estado a partir de los eventos que le vuelven por
 * {@code q.order.saga}, y el timeline lo deja consultable —incluidos los eventos que llegaron
 * fuera de orden y se ignoraron.
 *
 * <p>El publicador del outbox se apaga: los eventos terminales se quedan en la tabla y el test
 * asierta sobre lo que la transacción escribió. {@code concurrency=1} para que la secuencia de
 * eventos de una misma saga se aplique en el orden en que se publica.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "orderflow.outbox.publisher.enabled=false",
            "spring.rabbitmq.listener.simple.concurrency=1",
            "spring.rabbitmq.listener.simple.max-concurrency=1"
        })
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class OrderTimelineIT extends AbstractIntegrationTest {

    private static final String COLA = OrderflowTopology.QUEUE_ORDER_SAGA;
    private static final String DLQ = OrderflowTopology.deadLetterQueueOf(COLA);
    private static final Duration ESPERA = Duration.ofSeconds(20);

    private final TestRestTemplate http;
    private final RabbitTemplate rabbit;
    private final JdbcTemplate jdbc;
    private final RabbitAdmin admin;
    private final OutboxProbe outbox;
    private final AmqpProbe amqp;

    OrderTimelineIT(TestRestTemplate http, RabbitTemplate rabbit, JdbcTemplate jdbc) {
        this.http = http;
        this.rabbit = rabbit;
        this.jdbc = jdbc;
        this.admin = new RabbitAdmin(rabbit.getConnectionFactory());
        this.outbox = new OutboxProbe(jdbc);
        this.amqp = new AmqpProbe(rabbit);
    }

    @BeforeEach
    void estadoLimpio() {
        admin.purgeQueue(COLA);
        admin.purgeQueue(DLQ);
        jdbc.update("DELETE FROM processed_message");
    }

    // ---------- fixtures ----------

    /** Crea una orden real por la API: es la única forma legítima de que exista. */
    private UUID crearOrden() {
        HttpHeaders headers = new HttpHeaders();
        headers.add("Idempotency-Key", UUID.randomUUID().toString());
        Map<String, Object> cuerpo = Map.of(
                "customerId", UUID.randomUUID().toString(),
                "currency", "EUR",
                "lines", List.of(Map.of("sku", "SKU-SAGA", "qty", 2, "unitPrice", 15.50)));
        ResponseEntity<String> respuesta =
                http.exchange("/api/v1/orders", HttpMethod.POST, new HttpEntity<>(cuerpo, headers), String.class);
        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return UUID.fromString(leerJson(respuesta.getBody()).get("id").asText());
    }

    private <T extends EventData> String publicar(UUID orderId, T data) {
        EventEnvelope<T> sobre =
                EventEnvelope.of("/orderflow/test", "order/" + orderId, data, null, null, "00-trazaprueba-01");
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setMessageId(sobre.id());
        props.setType(sobre.type());
        rabbit.send(
                OrderflowTopology.EXCHANGE_EVENTS,
                sobre.type(),
                new Message(EventJson.toJson(sobre).getBytes(StandardCharsets.UTF_8), props));
        return sobre.id();
    }

    private String publicarReservaDe(UUID orderId) {
        return publicar(
                orderId,
                new InventoryReservedV1(
                        orderId,
                        UUID.randomUUID(),
                        List.of(new InventoryReservedV1.Line("SKU-SAGA", 2)),
                        new BigDecimal("31.00"),
                        "EUR"));
    }

    /** Directo a la cola, sin pasar por los bindings: simula uno mal puesto. */
    private void enviarALaCola(String type, String messageId, String cuerpo) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setMessageId(messageId);
        props.setType(type);
        rabbit.send("", COLA, new Message(cuerpo.getBytes(StandardCharsets.UTF_8), props));
    }

    // ---------- consultas ----------

    private static JsonNode leerJson(String json) {
        try {
            return EventJson.mapper().readTree(json);
        } catch (JacksonException e) {
            throw new AssertionError("JSON ilegible: " + json, e);
        }
    }

    private String estadoDe(UUID orderId) {
        return jdbc.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId);
    }

    private void esperarEstado(UUID orderId, String esperado) {
        Awaitility.await("la orden " + orderId + " llega a " + esperado)
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> assertThat(estadoDe(orderId))
                        .as("timeline: %s", timelineEnBruto(orderId))
                        .isEqualTo(esperado));
    }

    private List<Map<String, Object>> timelineEnBruto(UUID orderId) {
        return jdbc.queryForList(
                "SELECT event_type, from_status, to_status, outcome FROM order_event_log "
                        + "WHERE order_id = ? ORDER BY occurred_at, id",
                orderId);
    }

    private JsonNode timelinePorApi(UUID orderId) {
        ResponseEntity<String> respuesta = http.getForEntity("/api/v1/orders/{id}/events", String.class, orderId);
        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.OK);
        return leerJson(respuesta.getBody());
    }

    private Optional<Map<String, Object>> eventoEnOutbox(UUID orderId, String type) {
        return outbox.rowsOf(orderId.toString()).stream()
                .filter(fila -> type.equals(fila.get("event_type")))
                .findFirst();
    }

    private int enLaDlq() {
        QueueInformation info = admin.getQueueInfo(DLQ);
        assertThat(info)
                .as("la DLQ %s no existe: la topología no se declaró", DLQ)
                .isNotNull();
        return info.getMessageCount();
    }

    // ---------- tests ----------

    @Test
    void saga_reservaYPagoCorrectos_llevaLaOrdenAConfirmedYEmiteOrderConfirmed() {
        UUID orderId = crearOrden();

        publicarReservaDe(orderId);
        esperarEstado(orderId, "INVENTORY_RESERVED");
        publicar(orderId, new PaymentSucceededV1(orderId, UUID.randomUUID(), new BigDecimal("31.00"), "AUTH-1"));
        esperarEstado(orderId, "CONFIRMED");

        // el estado terminal produce su evento por el outbox, en la misma transacción
        assertThat(eventoEnOutbox(orderId, OrderConfirmedV1.TYPE)).isPresent();
        assertThat(timelineEnBruto(orderId))
                .extracting(fila -> fila.get("event_type") + ":" + fila.get("from_status") + "→" + fila.get("to_status")
                        + ":" + fila.get("outcome"))
                .containsExactly(
                        "inventory.reserved.v1:PENDING→INVENTORY_RESERVED:APPLIED",
                        "payment.succeeded.v1:INVENTORY_RESERVED→CONFIRMED:APPLIED");
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void saga_reservaFallida_cancelaLaOrdenConElMotivoDelEvento() {
        UUID orderId = crearOrden();

        publicar(
                orderId,
                new InventoryReservationFailedV1(
                        orderId,
                        InventoryReservationFailedV1.Reason.OUT_OF_STOCK,
                        List.of(new InventoryReservationFailedV1.MissingLine("SKU-SAGA", 2, 0))));

        esperarEstado(orderId, "CANCELLED");
        JsonNode cancelado = leerJson(eventoEnOutbox(orderId, OrderCancelledV1.TYPE)
                .orElseThrow()
                .get("payload")
                .toString());
        // el motivo viaja del evento de inventario al evento terminal: "cancelada" a secas
        // no le sirve a nadie
        assertThat(cancelado.get("data").get("reason").asText()).isEqualTo("OUT_OF_STOCK");
    }

    @Test
    void saga_pagoFallido_dejaLaOrdenEnCompensatingYNoEmiteEventoTerminal() {
        UUID orderId = crearOrden();

        publicarReservaDe(orderId);
        esperarEstado(orderId, "INVENTORY_RESERVED");
        publicar(orderId, new PaymentFailedV1(orderId, PaymentFailedV1.Reason.CARD_DECLINED, false));

        esperarEstado(orderId, "COMPENSATING");
        // COMPENSATING no es terminal: la orden no se cierra hasta que el stock vuelva (3.6)
        assertThat(eventoEnOutbox(orderId, OrderCancelledV1.TYPE)).isEmpty();
        assertThat(eventoEnOutbox(orderId, OrderConfirmedV1.TYPE)).isEmpty();
    }

    @Test
    void saga_eventoFueraDeOrden_seRegistraComoIgnoradoYHaceAckSinRomperNada() {
        UUID orderId = crearOrden();

        // un pago aceptado cuando la orden sigue en PENDING: PENDING no admite CONFIRMED
        publicar(orderId, new PaymentSucceededV1(orderId, UUID.randomUUID(), new BigDecimal("31.00"), "AUTH-1"));
        Awaitility.await("el evento fuera de orden queda registrado")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> assertThat(timelineEnBruto(orderId)).hasSize(1));

        assertThat(timelineEnBruto(orderId)).singleElement().satisfies(fila -> {
            assertThat(fila).containsEntry("outcome", "IGNORED_OUT_OF_ORDER");
            assertThat(fila).containsEntry("from_status", "PENDING");
            // no movió nada: por eso no hay estado de destino
            assertThat(fila.get("to_status")).isNull();
        });
        assertThat(estadoDe(orderId)).isEqualTo("PENDING");
        // tolerar el desorden es la garantía: ni se reintenta ni ensucia la DLQ
        assertThat(enLaDlq()).isZero();

        // y la orden sigue viva: el evento que sí toca se aplica con normalidad
        publicarReservaDe(orderId);
        esperarEstado(orderId, "INVENTORY_RESERVED");
    }

    @Test
    void saga_eventoDesconocidoDeSuFamilia_seDescartaConAckYNoBloqueaLaCola() {
        UUID orderId = crearOrden();

        // la cola escucha inventory.#: que inventario estrene un evento no es un fallo de la saga
        enviarALaCola("inventory.audited.v1", Ulid.generate(), "{}");
        publicarReservaDe(orderId);

        esperarEstado(orderId, "INVENTORY_RESERVED");
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void saga_mensajeSinTipo_vaALaDlqEnVezDeDescartarse() {
        String messageId = Ulid.generate();

        // sin tipo no se sabe ni a qué familia pertenece: no es un evento nuevo, está roto
        enviarALaCola(null, messageId, "{}");

        amqp.awaitRejectedAtFirstAttempt(COLA, DLQ, messageId, ESPERA);
    }

    @Test
    void getEvents_deUnaOrdenConSaga_devuelveElTimelineConElSobreCompleto() {
        UUID orderId = crearOrden();
        publicarReservaDe(orderId);
        esperarEstado(orderId, "INVENTORY_RESERVED");

        JsonNode timeline = timelinePorApi(orderId);

        assertThat(timeline).hasSize(1);
        JsonNode entrada = timeline.get(0);
        assertThat(entrada.get("eventType").asText()).isEqualTo(InventoryReservedV1.TYPE);
        assertThat(entrada.get("fromStatus").asText()).isEqualTo("PENDING");
        assertThat(entrada.get("toStatus").asText()).isEqualTo("INVENTORY_RESERVED");
        assertThat(entrada.get("outcome").asText()).isEqualTo("APPLIED");
        assertThat(Instant.parse(entrada.get("occurredAt").asText()))
                .isBefore(Instant.now().plusSeconds(1));
        // el sobre va anidado como JSON, no como cadena escapada
        assertThat(entrada.get("event").get("type").asText()).isEqualTo(InventoryReservedV1.TYPE);
        assertThat(entrada.get("event").get("data").get("orderId").asText()).isEqualTo(orderId.toString());
    }

    @Test
    void getEvents_deUnaOrdenReciénCreada_devuelveListaVacia() {
        UUID orderId = crearOrden();

        // existe pero todavía no le ha pasado nada: 200 con lista vacía, no 404
        assertThat(timelinePorApi(orderId)).isEmpty();
    }

    @Test
    void getEvents_deUnaOrdenQueNoExiste_devuelve404() {
        ResponseEntity<String> respuesta =
                http.getForEntity("/api/v1/orders/{id}/events", String.class, UUID.randomUUID());

        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }
}
