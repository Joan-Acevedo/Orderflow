package com.orderflow.payment.infrastructure;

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
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.PaymentFailedV1;
import com.orderflow.events.PaymentSucceededV1;
import com.orderflow.events.Ulid;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.payment.infrastructure.gateway.CircuitBreakingPaymentGateway;
import com.orderflow.testing.AbstractIntegrationTest;
import com.orderflow.testing.AmqpProbe;
import com.orderflow.testing.OutboxProbe;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;

/**
 * RF-05: llega {@code inventory.reserved.v1} por la cola real y el importe decide el desenlace
 * del cobro, con el intento y su evento escritos en la misma transacción.
 *
 * <p>El publicador del outbox se apaga a propósito: los eventos se quedan en la tabla y el test
 * asierta sobre lo que la transacción escribió, no sobre lo que un job asíncrono alcanzó a
 * publicar. Que salgan al broker ya lo prueba {@code OutboxPublisherIT}.
 */
@SpringBootTest(
        properties = {
            "orderflow.outbox.publisher.enabled=false",
            // sin latencia: el test no gana nada esperando 80 ms por mensaje
            "payment.simulator.latency=0ms"
        })
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class PaymentSimulatorIT extends AbstractIntegrationTest {

    private static final String CONSUMER = "payment.inventory-reserved";
    private static final String COLA = OrderflowTopology.QUEUE_PAYMENT_INVENTORY_RESERVED;
    private static final String DLQ = OrderflowTopology.deadLetterQueueOf(COLA);
    private static final Duration ESPERA = Duration.ofSeconds(20);

    private final RabbitTemplate rabbit;
    private final JdbcTemplate jdbc;
    private final RabbitAdmin admin;
    private final OutboxProbe outbox;
    private final AmqpProbe amqp;
    private final CircuitBreaker circuito;

    PaymentSimulatorIT(RabbitTemplate rabbit, JdbcTemplate jdbc, CircuitBreakerRegistry circuitos) {
        this.rabbit = rabbit;
        this.jdbc = jdbc;
        this.admin = new RabbitAdmin(rabbit.getConnectionFactory());
        this.outbox = new OutboxProbe(jdbc);
        this.amqp = new AmqpProbe(rabbit);
        this.circuito =
                circuitos.find(CircuitBreakingPaymentGateway.CIRCUIT_BREAKER).orElseThrow();
    }

    @BeforeEach
    void estadoLimpio() {
        admin.purgeQueue(COLA);
        admin.purgeQueue(DLQ);
        // refund antes que payment: lo referencia con una FK (V4, ADR-017)
        jdbc.update("DELETE FROM refund");
        jdbc.update("DELETE FROM payment");
        jdbc.update("DELETE FROM timed_out_order");
        jdbc.update("DELETE FROM outbox_event");
        jdbc.update("DELETE FROM processed_message");
        // El circuito del gateway es del contexto, compartido con las demás clases de IT: los fallos
        // que dejaron otras no deben abrirlo aquí (ADR-014). No reset(): no cancela el paso
        // programado a HALF_OPEN.
        circuito.transitionToClosedState();
    }

    // ---------- fixtures ----------

    private EventEnvelope<InventoryReservedV1> unaReserva(UUID orderId, String importe) {
        InventoryReservedV1 data = new InventoryReservedV1(
                orderId,
                UUID.randomUUID(),
                List.of(new InventoryReservedV1.Line("SKU-1", 1)),
                new BigDecimal(importe),
                "EUR");
        return EventEnvelope.of("/orderflow/test", "order/" + orderId, data, null, null, "00-trazaprueba-01");
    }

    /** Publica al exchange de negocio igual que lo haría el publicador del outbox. */
    private void publicar(EventEnvelope<InventoryReservedV1> envelope, String messageId) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setMessageId(messageId);
        props.setType(envelope.type());
        rabbit.send(
                OrderflowTopology.EXCHANGE_EVENTS,
                envelope.type(),
                new Message(EventJson.toJson(envelope).getBytes(StandardCharsets.UTF_8), props));
    }

    private void publicar(EventEnvelope<InventoryReservedV1> envelope) {
        publicar(envelope, envelope.id());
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

    private Map<String, Object> cobroDe(UUID orderId) {
        return jdbc.queryForMap(
                "SELECT status, amount, currency, authorization_code, failure_reason "
                        + "FROM payment WHERE order_id = ?",
                orderId);
    }

    private int cobrosDe(UUID orderId) {
        Integer n = jdbc.queryForObject("SELECT count(*) FROM payment WHERE order_id = ?", Integer.class, orderId);
        return n != null ? n : 0;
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
    void inventoryReserved_conImporteSinReglas_cobraYDejaPaymentSucceededEnElOutbox() {
        UUID orderId = UUID.randomUUID();
        EventEnvelope<InventoryReservedV1> reserva = unaReserva(orderId, "31.00");

        publicar(reserva);

        JsonNode evento = esperarEventoEnOutbox(orderId, PaymentSucceededV1.TYPE);
        Map<String, Object> cobro = cobroDe(orderId);
        assertThat(cobro).containsEntry("status", "SUCCEEDED").containsEntry("currency", "EUR");
        assertThat((BigDecimal) cobro.get("amount")).isEqualByComparingTo("31.00");
        assertThat(cobro.get("authorization_code").toString()).startsWith("AUTH-");
        assertThat(cobro.get("failure_reason")).isNull();

        assertThat(evento.get("data").get("orderId").asText()).isEqualTo(orderId.toString());
        assertThat(evento.get("data").get("amount").decimalValue()).isEqualByComparingTo("31.00");
        assertThat(evento.get("data").get("authorizationCode").asText())
                .isEqualTo(cobro.get("authorization_code").toString());
        // la saga se sigue por la correlación; la causación encadena con el evento de entrada
        assertThat(evento.get("correlationid").asText()).isEqualTo(reserva.correlationId());
        assertThat(evento.get("causationid").asText()).isEqualTo(reserva.id());
        // el efecto pasó por el IdempotentHandler: la marca comiteó con el cobro
        assertThat(marcado(reserva.id())).isTrue();
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void inventoryReserved_conImporteTerminadoEn13_dejaPaymentFailedPermanente() {
        UUID orderId = UUID.randomUUID();

        publicar(unaReserva(orderId, "31.13"));

        JsonNode evento = esperarEventoEnOutbox(orderId, PaymentFailedV1.TYPE);
        assertThat(evento.get("data").get("reason").asText()).isEqualTo("CARD_DECLINED");
        // una tarjeta rechazada no mejora esperando: quien lo lea no debe reintentar
        assertThat(evento.get("data").get("retriable").asBoolean()).isFalse();

        Map<String, Object> cobro = cobroDe(orderId);
        assertThat(cobro).containsEntry("status", "FAILED").containsEntry("failure_reason", "CARD_DECLINED");
        assertThat(cobro.get("authorization_code")).isNull();
        assertThat(enLaDlq()).isZero();
    }

    // El gateway que no responde nunca (importe > 5000) es RF-08 y tiene su propio test:
    // RetryAndDlqIT, que además comprueba el diagnóstico que llega a la DLQ.

    @Test
    void inventoryReserved_siElGatewayRespondeAlCuartoIntento_cobraUnaSolaVez() {
        UUID orderId = UUID.randomUUID();
        EventEnvelope<InventoryReservedV1> reserva = unaReserva(orderId, "31.99");

        publicar(reserva);

        // los tres timeouts anteriores no dejan rastro: ni cobro, ni evento, ni marca que hiciera
        // pasar el reintento por duplicado
        esperarEventoEnOutbox(orderId, PaymentSucceededV1.TYPE);
        assertThat(outbox.rowsOf(orderId.toString())).hasSize(1);
        assertThat(cobroDe(orderId)).containsEntry("status", "SUCCEEDED");
        assertThat(marcado(reserva.id())).isTrue();
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void inventoryReserved_delMismaOrdenConOtroMessageId_noCobraDosVeces() {
        UUID orderId = UUID.randomUUID();
        EventEnvelope<InventoryReservedV1> reserva = unaReserva(orderId, "31.00");

        publicar(reserva);
        esperarEventoEnOutbox(orderId, PaymentSucceededV1.TYPE);

        // message_id distinto ⇒ processed_message NO lo ve como duplicado; lo para el
        // UNIQUE (order_id), que es la segunda línea de defensa
        String otroId = Ulid.generate();
        publicar(reserva, otroId);
        Awaitility.await("segunda entrega procesada")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> assertThat(marcado(otroId)).isTrue());

        assertThat(cobrosDe(orderId)).isEqualTo(1);
        assertThat(outbox.rowsOf(orderId.toString())).hasSize(1);
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void mensajeDeUnTipoDesconocido_vaALaDlqEnVezDeDescartarse() {
        String messageId = Ulid.generate();

        enviarALaCola("inventory.released.v1", messageId, "{}");

        amqp.awaitDeadLetteredAtFirstAttempt(DLQ, messageId, "permanent", ESPERA);
    }
}
