package com.orderflow.payment.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestConstructor;

import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.messaging.retry.RetryProperties;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.payment.application.GatewayUnavailableException;
import com.orderflow.payment.infrastructure.gateway.CircuitBreakingPaymentGateway;
import com.orderflow.testing.AbstractIntegrationTest;
import com.orderflow.testing.AmqpProbe;
import com.orderflow.testing.OutboxProbe;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;

/**
 * RF-08, uno de los tests de docs/PLAN.md §7.2: el gateway no responde nunca, el cobro recorre los
 * cuatro escalones (con los TTL cortos del perfil {@code it}) y aterriza en la DLQ con un
 * diagnóstico que se lee sin abrir un log (ADR-012).
 *
 * <p>La cuenta de reintentos y el motivo los escribe el código bajo prueba: solos, dirían que hubo
 * escalones aunque el mensaje no hubiera pasado por ninguno. Que esperó en los cuatro lo dice el
 * tiempo, que el broker impone con los TTL. {@code x-death} no sirve: RabbitMQ 4 descarta el que
 * publica un cliente, así que cada copia pierde el historial y la DLQ nunca lo recibe.
 */
@SpringBootTest(
        properties = {
            "orderflow.outbox.publisher.enabled=false",
            // sin latencia: el test no gana nada esperando 80 ms por intento
            "payment.simulator.latency=0ms"
        })
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class RetryAndDlqIT extends AbstractIntegrationTest {

    private static final String CONSUMER = "payment.inventory-reserved";
    private static final String COLA = OrderflowTopology.QUEUE_PAYMENT_INVENTORY_RESERVED;
    private static final String DLQ = OrderflowTopology.deadLetterQueueOf(COLA);
    private static final Duration ESPERA = Duration.ofSeconds(20);

    /** Por encima de 5000 el simulador devuelve GATEWAY_TIMEOUT en todos los intentos. */
    private static final String IMPORTE_SIN_RESPUESTA = "9999.00";

    private final RabbitTemplate rabbit;
    private final JdbcTemplate jdbc;
    private final RetryProperties retry;
    private final RabbitAdmin admin;
    private final OutboxProbe outbox;
    private final AmqpProbe amqp;
    private final CircuitBreaker circuito;

    RetryAndDlqIT(RabbitTemplate rabbit, JdbcTemplate jdbc, RetryProperties retry, CircuitBreakerRegistry circuitos) {
        this.rabbit = rabbit;
        this.jdbc = jdbc;
        this.retry = retry;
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

    @Test
    void inventoryReserved_siElGatewayNuncaResponde_recorreLosEscalonesYLlegaALaDlqConSuDiagnostico() {
        UUID orderId = UUID.randomUUID();
        EventEnvelope<InventoryReservedV1> reserva = unaReserva(orderId);
        Instant antes = Instant.now();

        publicar(reserva);

        Message muerto = amqp.awaitMessageContaining(DLQ, orderId.toString(), ESPERA);
        MessageProperties props = muerto.getMessageProperties();
        assertThat(props.getMessageId()).isEqualTo(reserva.id());
        assertThat(Duration.between(
                        antes,
                        Instant.parse(props.getHeaders().get("x-failed-at").toString())))
                .as("esperó en los cuatro escalones: antes no pudo llegar")
                .isGreaterThanOrEqualTo(retry.tiers().stream().reduce(Duration.ZERO, Duration::plus));
        assertThat(props.getHeaders())
                .containsEntry("x-death-reason", "retries-exhausted")
                .containsEntry("x-retry-count", retry.tiers().size())
                .containsEntry("x-exception-class", GatewayUnavailableException.class.getName())
                // a dónde volver a publicarlo en un replay, aunque la última vez llegara de un escalón
                .containsEntry("x-original-exchange", OrderflowTopology.EXCHANGE_EVENTS)
                .containsEntry("x-original-routing-key", InventoryReservedV1.TYPE);
        assertThat(props.getHeaders().get("x-exception-message").toString())
                .contains(orderId.toString())
                .contains("GATEWAY_TIMEOUT");
        assertThat(props.getHeaders()).containsKeys("x-stacktrace", "x-failed-at");
        // ningún contador que contradiga a x-retry-count (el retry-count que deriva Spring AMQP 3.2)
        assertThat(props.getRetryCount()).isZero();

        // Un timeout no dice que el cobro fallara, dice que no se sabe. Emitir payment.failed
        // compensaría una orden que quizá esté cobrada.
        assertThat(outbox.rowsOf(orderId.toString())).isEmpty();
        assertThat(cobrosDe(orderId)).isZero();
        // sin marca: un replay desde la DLQ tiene que volver a intentarlo, no descartarse
        assertThat(marcado(reserva.id())).isFalse();
    }

    // ---------- apoyo ----------

    private static EventEnvelope<InventoryReservedV1> unaReserva(UUID orderId) {
        InventoryReservedV1 data = new InventoryReservedV1(
                orderId,
                UUID.randomUUID(),
                List.of(new InventoryReservedV1.Line("SKU-1", 1)),
                new BigDecimal(IMPORTE_SIN_RESPUESTA),
                "EUR");
        return EventEnvelope.of("/orderflow/test", "order/" + orderId, data, null, null, "00-trazaprueba-01");
    }

    /** Publica al exchange de negocio igual que lo haría el publicador del outbox. */
    private void publicar(EventEnvelope<InventoryReservedV1> envelope) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setMessageId(envelope.id());
        props.setType(envelope.type());
        rabbit.send(
                OrderflowTopology.EXCHANGE_EVENTS,
                envelope.type(),
                new Message(EventJson.toJson(envelope).getBytes(StandardCharsets.UTF_8), props));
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
}
