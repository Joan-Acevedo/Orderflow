package com.orderflow.inventory.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestConstructor;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.JsonNode;
import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.InventoryReservationFailedV1;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.events.Ulid;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.testing.AbstractIntegrationTest;
import com.orderflow.testing.AmqpProbe;
import com.orderflow.testing.OutboxProbe;

/**
 * RF-04: llega {@code order.created.v1} por la cola real y el servicio reserva el stock y deja
 * su evento de salida en el outbox, todo dentro de una transacción.
 *
 * <p>El publicador del outbox se apaga a propósito: así los eventos se quedan en la tabla y el
 * test asierta sobre lo que la transacción escribió, no sobre lo que un job asíncrono alcanzó
 * a publicar. Que salgan al broker ya lo prueba {@code OutboxPublisherIT}.
 *
 * <p>{@code concurrency=1} para que el orden de entrega sea determinista en el test del evento
 * sin manejador; en producción la concurrencia es la de {@code application.yml}.
 */
@SpringBootTest(
        properties = {
            "orderflow.outbox.publisher.enabled=false",
            "spring.rabbitmq.listener.simple.concurrency=1",
            "spring.rabbitmq.listener.simple.max-concurrency=1"
        })
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class InventoryReservationIT extends AbstractIntegrationTest {

    private static final String CONSUMER = "inventory.order-created";
    private static final String COLA = OrderflowTopology.QUEUE_INVENTORY_ORDER_CREATED;
    private static final String DLQ = OrderflowTopology.deadLetterQueueOf(COLA);
    private static final Duration ESPERA = Duration.ofSeconds(20);

    private final RabbitTemplate rabbit;
    private final JdbcTemplate jdbc;
    private final RabbitAdmin admin;
    private final OutboxProbe outbox;
    private final AmqpProbe amqp;

    InventoryReservationIT(RabbitTemplate rabbit, JdbcTemplate jdbc) {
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
        jdbc.update("DELETE FROM stock_reservation");
        jdbc.update("DELETE FROM outbox_event");
        jdbc.update("DELETE FROM processed_message");
    }

    // ---------- fixtures ----------

    private String unSkuNuevo(int disponible) {
        String sku = "SKU-IT-" + UUID.randomUUID().toString().substring(0, 8);
        jdbc.update("INSERT INTO stock_item (sku, available, reserved) VALUES (?, ?, 0)", sku, disponible);
        return sku;
    }

    private EventEnvelope<OrderCreatedV1> unaOrden(UUID orderId, String sku, int qty) {
        OrderCreatedV1 data = new OrderCreatedV1(
                orderId,
                UUID.randomUUID(),
                List.of(new OrderCreatedV1.Line(sku, qty, new BigDecimal("10.00"))),
                new BigDecimal("10.00").multiply(BigDecimal.valueOf(qty)),
                "EUR");
        return EventEnvelope.of("/orderflow/test", "order/" + orderId, data, null, null, "00-trazaprueba-01");
    }

    /** Publica al exchange de negocio igual que lo haría el publicador del outbox. */
    private void publicar(String type, String messageId, String cuerpo) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setMessageId(messageId);
        props.setType(type);
        rabbit.send(
                OrderflowTopology.EXCHANGE_EVENTS, type, new Message(cuerpo.getBytes(StandardCharsets.UTF_8), props));
    }

    private void publicar(EventEnvelope<OrderCreatedV1> envelope) {
        publicar(envelope.type(), envelope.id(), EventJson.toJson(envelope));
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

    private Map<String, Object> stock(String sku) {
        return jdbc.queryForMap("SELECT available, reserved FROM stock_item WHERE sku = ?", sku);
    }

    private Optional<Map<String, Object>> eventoEnOutbox(UUID orderId, String type) {
        return outbox.rowsOf(orderId.toString()).stream()
                .filter(fila -> type.equals(fila.get("event_type")))
                .findFirst();
    }

    private JsonNode esperarEventoEnOutbox(UUID orderId, String type) {
        Awaitility.await("evento " + type + " en el outbox de la orden " + orderId)
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> assertThat(eventoEnOutbox(orderId, type))
                        .as("filas de outbox de la orden: %s", outbox.rowsOf(orderId.toString()))
                        .isPresent());
        return leerJson(
                eventoEnOutbox(orderId, type).orElseThrow().get("payload").toString());
    }

    private static JsonNode leerJson(String json) {
        try {
            return EventJson.mapper().readTree(json);
        } catch (JacksonException e) {
            throw new AssertionError("JSON ilegible: " + json, e);
        }
    }

    private boolean marcado(String messageId) {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM processed_message WHERE consumer_name = ? AND message_id = ?",
                Integer.class,
                CONSUMER,
                messageId);
        return n != null && n == 1;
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
    void orderCreated_conStockSuficiente_reservaYDejaInventoryReservedEnElOutbox() {
        String sku = unSkuNuevo(10);
        UUID orderId = UUID.randomUUID();
        EventEnvelope<OrderCreatedV1> orden = unaOrden(orderId, sku, 3);

        publicar(orden);

        JsonNode evento = esperarEventoEnOutbox(orderId, InventoryReservedV1.TYPE);
        assertThat(stock(sku)).containsEntry("available", 7).containsEntry("reserved", 3);
        Map<String, Object> reserva = jdbc.queryForMap(
                "SELECT status, lines::text AS lines FROM stock_reservation WHERE order_id = ?", orderId);
        assertThat(reserva).containsEntry("status", "RESERVED");
        // se compara el JSON parseado, no el texto: jsonb reordena las claves y añade espacios
        JsonNode lineasGuardadas = leerJson(reserva.get("lines").toString());
        assertThat(lineasGuardadas).hasSize(1);
        assertThat(lineasGuardadas.get(0).get("sku").asText()).isEqualTo(sku);
        assertThat(lineasGuardadas.get(0).get("qty").asInt()).isEqualTo(3);

        assertThat(evento.get("data").get("orderId").asText()).isEqualTo(orderId.toString());
        assertThat(evento.get("data").get("lines").get(0).get("qty").asInt()).isEqualTo(3);
        // contexto de saga copiado del order.created.v1: sin esto payment-service no sabría
        // cuánto cobrar y habría que preguntárselo a order-service (ADR-009)
        assertThat(evento.get("data").get("amount").decimalValue()).isEqualByComparingTo("30.00");
        assertThat(evento.get("data").get("currency").asText()).isEqualTo("EUR");
        // la saga se sigue por la correlación, y la causación encadena con el evento de entrada
        assertThat(evento.get("correlationid").asText()).isEqualTo(orden.correlationId());
        assertThat(evento.get("causationid").asText()).isEqualTo(orden.id());
        assertThat(evento.get("traceparent").asText()).isEqualTo("00-trazaprueba-01");
        // el efecto pasó por el IdempotentHandler: la marca comiteó con la reserva
        assertThat(marcado(orden.id())).isTrue();
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void orderCreated_sinStockSuficiente_noReservaYDejaInventoryReservationFailedEnElOutbox() {
        String sku = unSkuNuevo(1);
        UUID orderId = UUID.randomUUID();

        publicar(unaOrden(orderId, sku, 5));

        JsonNode evento = esperarEventoEnOutbox(orderId, InventoryReservationFailedV1.TYPE);
        assertThat(evento.get("data").get("reason").asText()).isEqualTo("OUT_OF_STOCK");
        JsonNode faltante = evento.get("data").get("missing").get(0);
        assertThat(faltante.get("sku").asText()).isEqualTo(sku);
        assertThat(faltante.get("requested").asInt()).isEqualTo(5);
        assertThat(faltante.get("available").asInt()).isEqualTo(1);
        // el rechazo no toca las existencias ni crea reserva…
        assertThat(stock(sku)).containsEntry("available", 1).containsEntry("reserved", 0);
        assertThat(reservasDe(orderId)).isZero();
        // …pero SÍ produce evento: sin él la orden se quedaría en PENDING hasta el timeout
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void orderCreated_conSkuFueraDelCatalogo_dejaElFalloConRazonUnknownSku() {
        UUID orderId = UUID.randomUUID();

        publicar(unaOrden(orderId, "SKU-QUE-NO-EXISTE", 1));

        JsonNode evento = esperarEventoEnOutbox(orderId, InventoryReservationFailedV1.TYPE);
        assertThat(evento.get("data").get("reason").asText()).isEqualTo("UNKNOWN_SKU");
        assertThat(reservasDe(orderId)).isZero();
    }

    @Test
    void mensajeDeUnTipoSinManejador_seDescartaConAckYNoBloqueaLaCola() {
        String sku = unSkuNuevo(5);
        UUID orderId = UUID.randomUUID();
        String idIgnorado = "01IGNORADOIGNORADOIGNORAD0";

        // payment.failed.v1 está enlazado a esta cola desde la tarea 1.7, pero su manejador
        // (liberar el stock) no llega hasta la 3.6
        publicar("payment.failed.v1", idIgnorado, "{}");
        publicar(unaOrden(orderId, sku, 1));

        esperarEventoEnOutbox(orderId, InventoryReservedV1.TYPE);
        assertThat(marcado(idIgnorado)).isFalse();
        // ni se reintenta ni ensucia la DLQ: nadie lo maneja todavía, no está roto
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void orderCreated_conJsonRoto_vaALaDlqAlPrimerIntento() {
        String messageId = Ulid.generate();

        publicar(OrderCreatedV1.TYPE, messageId, "{\"id\": ");

        amqp.awaitDeadLetteredAtFirstAttempt(DLQ, messageId, "permanent", ESPERA);
    }

    @Test
    void mensajeDeUnTipoDesconocido_vaALaDlqEnVezDeDescartarse() {
        String messageId = Ulid.generate();

        // esta cola no usa comodines: un tipo que nadie conoce es un binding mal puesto, y
        // descartarlo con ack borraría la única prueba
        enviarALaCola("order.archived.v1", messageId, "{}");

        amqp.awaitDeadLetteredAtFirstAttempt(DLQ, messageId, "permanent", ESPERA);
    }

    private int reservasDe(UUID orderId) {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM stock_reservation WHERE order_id = ?", Integer.class, orderId);
        return n != null ? n : 0;
    }
}
