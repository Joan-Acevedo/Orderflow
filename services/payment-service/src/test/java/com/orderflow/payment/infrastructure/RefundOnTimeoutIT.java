package com.orderflow.payment.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import javax.sql.DataSource;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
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
import com.orderflow.events.EventData;
import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.OrderTimedOutV1;
import com.orderflow.events.PaymentFailedV1;
import com.orderflow.events.PaymentRefundedV1;
import com.orderflow.events.PaymentSucceededV1;
import com.orderflow.events.Ulid;
import com.orderflow.messaging.retry.RetryProperties;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.payment.application.GatewayUnavailableException;
import com.orderflow.payment.infrastructure.gateway.CircuitBreakingPaymentGateway;
import com.orderflow.payment.infrastructure.persistence.PostgresAdvisoryOrderLock;
import com.orderflow.testing.AbstractIntegrationTest;
import com.orderflow.testing.AmqpProbe;
import com.orderflow.testing.OutboxProbe;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;

/**
 * RF-09 y RF-11, la parte de la compensación que vive en payment (ADR-017): llega
 * {@code order.timed_out.v1} por la cola real y el cobro se devuelve con {@code payment.refunded.v1}
 * en el outbox, o queda una lápida que impide cobrar el {@code inventory.reserved.v1} que llegue
 * después.
 *
 * <p>Lo que más importa son las dos carreras con el cobro, que se fuerzan en un orden fijo y sin
 * esperas a ciegas: el test toma el cerrojo de la orden en una transacción propia, deja a medio
 * comitear lo que haría el otro camino, y comprueba en {@code pg_stat_activity} que el consumidor
 * espera ese cerrojo antes de soltarlo. Sin el cerrojo, el vencimiento no vería el cobro en curso
 * (y la orden quedaría cobrada) y el cobro no vería la lápida (y llamaría al gateway).
 *
 * <p>Comparte contexto de Spring con los demás IT del servicio, con las mismas properties: el
 * circuito del gateway vive en el contexto, y con dos contextos cada mensaje lo procesaría uno u
 * otro al azar ({@code CircuitBreakerIT}). Por eso el circuito se cierra antes y después de cada
 * test, y {@code transitionToClosedState()} deja además sus métricas a cero: así se puede afirmar
 * que el gateway no se llamó.
 */
@SpringBootTest(
        properties = {
            "orderflow.outbox.publisher.enabled=false",
            // sin latencia: el test no gana nada esperando 80 ms por intento
            "payment.simulator.latency=0ms"
        })
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class RefundOnTimeoutIT extends AbstractIntegrationTest {

    private static final String CONSUMER = "payment.inventory-reserved";
    private static final String COLA = OrderflowTopology.QUEUE_PAYMENT_INVENTORY_RESERVED;
    private static final String DLQ = OrderflowTopology.deadLetterQueueOf(COLA);
    private static final Duration ESPERA = Duration.ofSeconds(20);

    /** Sin regla que lo case: el gateway lo autoriza. */
    private static final String IMPORTE_CORRECTO = "31.00";
    /** Termina en .13: CARD_DECLINED. */
    private static final String IMPORTE_RECHAZADO = "31.13";

    private final RabbitTemplate rabbit;
    private final JdbcTemplate jdbc;
    private final DataSource dataSource;
    private final RetryProperties retry;
    private final CircuitBreaker circuito;
    private final RabbitAdmin admin;
    private final OutboxProbe outbox;
    private final AmqpProbe amqp;

    RefundOnTimeoutIT(
            RabbitTemplate rabbit,
            JdbcTemplate jdbc,
            DataSource dataSource,
            RetryProperties retry,
            CircuitBreakerRegistry circuitos) {
        this.rabbit = rabbit;
        this.jdbc = jdbc;
        this.dataSource = dataSource;
        this.retry = retry;
        this.circuito =
                circuitos.find(CircuitBreakingPaymentGateway.CIRCUIT_BREAKER).orElseThrow();
        this.admin = new RabbitAdmin(rabbit.getConnectionFactory());
        this.outbox = new OutboxProbe(jdbc);
        this.amqp = new AmqpProbe(rabbit);
    }

    @BeforeEach
    void estadoLimpio() {
        admin.purgeQueue(COLA);
        admin.purgeQueue(DLQ);
        retry.tiers().forEach(ttl -> admin.purgeQueue(OrderflowTopology.retryQueueOf(COLA, ttl)));
        jdbc.update("DELETE FROM refund");
        jdbc.update("DELETE FROM payment");
        jdbc.update("DELETE FROM timed_out_order");
        jdbc.update("DELETE FROM outbox_event");
        jdbc.update("DELETE FROM processed_message");
        cerrarElCircuito();
    }

    /** Los demás IT cuentan con encontrar el circuito cerrado ({@code CircuitBreakerIT}). */
    @AfterEach
    void cerrarElCircuito() {
        circuito.transitionToClosedState();
    }

    // ---------- tests ----------

    @Test
    void orderTimedOut_conElCobroAutorizado_loDevuelveYDejaPaymentRefundedEnElOutbox() {
        UUID orderId = UUID.randomUUID();
        EventEnvelope<InventoryReservedV1> reserva = cobrar(orderId, IMPORTE_CORRECTO);
        UUID paymentId = idDelCobro(orderId);
        EventEnvelope<OrderTimedOutV1> vencimiento = vencimientoDe(orderId, reserva.correlationId());

        publicar(vencimiento);

        JsonNode evento = esperarEventoEnOutbox(orderId, PaymentRefundedV1.TYPE);
        Map<String, Object> devolucion =
                jdbc.queryForMap("SELECT id, amount, currency, reason FROM refund WHERE payment_id = ?", paymentId);
        assertThat((BigDecimal) devolucion.get("amount"))
                .as("se devuelve el importe entero")
                .isEqualByComparingTo(IMPORTE_CORRECTO);
        assertThat(devolucion).containsEntry("currency", "EUR").containsEntry("reason", OrderTimedOutV1.REASON);

        JsonNode data = evento.get("data");
        assertThat(data.get("orderId").asText()).isEqualTo(orderId.toString());
        assertThat(data.get("paymentId").asText()).isEqualTo(paymentId.toString());
        assertThat(data.get("refundId").asText()).isEqualTo(devolucion.get("id").toString());
        assertThat(data.get("amount").decimalValue()).isEqualByComparingTo(IMPORTE_CORRECTO);
        assertThat(data.get("reason").asText()).isEqualTo(OrderTimedOutV1.REASON);
        // la devolución sigue en la misma saga y cuelga del vencimiento que la pidió
        assertThat(evento.get("correlationid").asText()).isEqualTo(reserva.correlationId());
        assertThat(evento.get("causationid").asText()).isEqualTo(vencimiento.id());
        assertThat(evento.get("traceparent").asText()).isEqualTo(vencimiento.traceparent());
        assertThat(hayLapida(orderId)).isTrue();
        assertThat(marcado(vencimiento.id())).isTrue();
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void orderTimedOutConOtroMessageId_sobreUnCobroYaDevuelto_esUnNoOpSinSegundoEvento() {
        UUID orderId = UUID.randomUUID();
        EventEnvelope<InventoryReservedV1> reserva = cobrar(orderId, IMPORTE_CORRECTO);
        publicar(vencimientoDe(orderId, reserva.correlationId()));
        esperarEventoEnOutbox(orderId, PaymentRefundedV1.TYPE);

        // otro id: processed_message no lo reconoce y el efecto entra en la transacción. Lo único
        // que impide devolver dos veces es la fila de refund
        EventEnvelope<OrderTimedOutV1> segundo = vencimientoDe(orderId, reserva.correlationId());
        publicar(segundo);

        // la marca comitea: el no-op es un desenlace correcto, no un fallo que reintentar
        Awaitility.await("el segundo order.timed_out.v1 queda procesado")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(100))
                .until(() -> marcado(segundo.id()));
        assertThat(devolucionesDe(orderId))
                .as("el cobro se devuelve una sola vez")
                .isOne();
        assertThat(eventosDe(orderId, PaymentRefundedV1.TYPE))
                .as("un solo aviso: el primero ya salió con la devolución")
                .hasSize(1);
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void orderTimedOut_sinCobro_dejaUnaLapidaYElInventoryReservedTardioNoSeCobra() {
        UUID orderId = UUID.randomUUID();
        EventEnvelope<OrderTimedOutV1> vencimiento = vencimientoDe(orderId, Ulid.generate());

        // el vencimiento adelanta al cobro: inventory.reserved.v1 estaba en un escalón de retry, o
        // inventario reservó tarde. No es una anomalía y no va a la DLQ
        publicar(vencimiento);
        Awaitility.await("el order.timed_out.v1 queda procesado")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(100))
                .until(() -> marcado(vencimiento.id()));
        assertThat(hayLapida(orderId)).isTrue();
        // no se devolvió nada, así que no hay nada que anunciar
        assertThat(outbox.rowsOf(orderId.toString())).isEmpty();

        // Ahora llega la reserva. Sin la lápida, la orden ya cancelada quedaría cobrada
        EventEnvelope<InventoryReservedV1> tardia = unaReserva(orderId, IMPORTE_CORRECTO);
        publicar(tardia);
        Awaitility.await("el inventory.reserved.v1 tardío queda procesado")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(100))
                .until(() -> marcado(tardia.id()));

        assertThat(cobrosDe(orderId)).as("la orden vencida no se cobra").isZero();
        assertThat(outbox.rowsOf(orderId.toString())).isEmpty();
        assertThat(llamadasAlGateway()).as("ni siquiera se llama al gateway").isZero();
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void orderTimedOut_conElCobroRechazado_noDevuelveNada() {
        UUID orderId = UUID.randomUUID();
        EventEnvelope<InventoryReservedV1> reserva = unaReserva(orderId, IMPORTE_RECHAZADO);
        publicar(reserva);
        esperarEventoEnOutbox(orderId, PaymentFailedV1.TYPE);
        EventEnvelope<OrderTimedOutV1> vencimiento = vencimientoDe(orderId, reserva.correlationId());

        publicar(vencimiento);

        Awaitility.await("el order.timed_out.v1 queda procesado")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(100))
                .until(() -> marcado(vencimiento.id()));
        // un cobro rechazado no movió dinero: no hay devolución ni aviso
        assertThat(devolucionesDe(orderId)).isZero();
        assertThat(outbox.rowsOf(orderId.toString())).singleElement().satisfies(fila -> assertThat(fila)
                .containsEntry("event_type", PaymentFailedV1.TYPE));
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void orderTimedOut_mientrasElCobroEstaEnCurso_esperaAlCobroYLoDevuelve() throws Exception {
        // La carrera del caso 1 de ADR-016: payment vuelve y procesa a la vez la reserva y el
        // vencimiento que tenía en cola. El cobro está a medio comitear en una transacción del test
        // que tiene el cerrojo de la orden
        UUID orderId = UUID.randomUUID();
        EventEnvelope<OrderTimedOutV1> vencimiento = vencimientoDe(orderId, Ulid.generate());
        UUID paymentId;
        try (Connection cobro = dataSource.getConnection()) {
            cobro.setAutoCommit(false);
            tomarElCerrojoDeLaOrden(cobro, orderId);
            paymentId = cobrarSinComitear(cobro, orderId);

            publicar(vencimiento);
            // sin el cerrojo, el vencimiento no vería el cobro sin comitear, dejaría la lápida y
            // haría ack: la orden quedaría cobrada sin que nadie la devolviera
            Awaitility.await("el vencimiento espera el cerrojo de la orden")
                    .atMost(ESPERA)
                    .pollInterval(Duration.ofMillis(50))
                    .until(this::alguienEsperaUnCerrojoConsultivo);

            cobro.commit();
        }

        JsonNode evento = esperarEventoEnOutbox(orderId, PaymentRefundedV1.TYPE);
        assertThat(evento.get("data").get("paymentId").asText()).isEqualTo(paymentId.toString());
        assertThat(devolucionesDe(orderId)).isOne();
        assertThat(marcado(vencimiento.id())).isTrue();
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void inventoryReserved_mientrasElVencimientoEstaEnCurso_esperaYNoLlamaAlGateway() throws Exception {
        // La carrera del caso 2 de ADR-016: el cobro vuelve de un escalón de retry justo cuando se
        // procesa el vencimiento. La lápida está a medio comitear en una transacción del test que
        // tiene el cerrojo de la orden
        UUID orderId = UUID.randomUUID();
        EventEnvelope<InventoryReservedV1> reserva = unaReserva(orderId, IMPORTE_CORRECTO);
        try (Connection vencimiento = dataSource.getConnection()) {
            vencimiento.setAutoCommit(false);
            tomarElCerrojoDeLaOrden(vencimiento, orderId);
            dejarLapidaSinComitear(vencimiento, orderId);

            publicar(reserva);
            Awaitility.await("el cobro espera el cerrojo de la orden")
                    .atMost(ESPERA)
                    .pollInterval(Duration.ofMillis(50))
                    .until(this::alguienEsperaUnCerrojoConsultivo);

            vencimiento.commit();
        }

        Awaitility.await("el inventory.reserved.v1 queda procesado")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(100))
                .until(() -> marcado(reserva.id()));
        assertThat(cobrosDe(orderId)).isZero();
        assertThat(outbox.rowsOf(orderId.toString())).isEmpty();
        // Lo que distingue el cerrojo de un choque en un UNIQUE (alternativa A de ADR-017): el cobro
        // lee la lápida ANTES de llamar al gateway, así que no hay cargo que deshacer
        assertThat(llamadasAlGateway())
                .as("el cobro no llega a llamar al gateway")
                .isZero();
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void orderTimedOut_conElCircuitoAbierto_noDevuelveYAgotaLosEscalonesHastaLaDlq() {
        UUID orderId = UUID.randomUUID();
        EventEnvelope<InventoryReservedV1> reserva = cobrar(orderId, IMPORTE_CORRECTO);
        circuito.transitionToOpenState();
        EventEnvelope<OrderTimedOutV1> vencimiento = vencimientoDe(orderId, reserva.correlationId());

        publicar(vencimiento);

        // Transitorio, como un cobro con el circuito abierto: recorre los escalones (1 s en el perfil
        // it, menos que los 10 s que el circuito espera en OPEN) y acaba en la DLQ
        Message muerto = amqp.awaitMessageContaining(DLQ, orderId.toString(), ESPERA);
        assertThat(muerto.getMessageProperties().getMessageId()).isEqualTo(vencimiento.id());
        assertThat(muerto.getMessageProperties().getHeaders())
                .containsEntry("x-death-reason", "retries-exhausted")
                .containsEntry("x-retry-count", retry.tiers().size())
                .containsEntry("x-exception-class", GatewayUnavailableException.class.getName());
        assertThat(muerto.getMessageProperties()
                        .getHeaders()
                        .get("x-exception-message")
                        .toString())
                .contains(orderId.toString())
                .contains("devolver");
        assertThat(devolucionesDe(orderId)).isZero();
        assertThat(eventosDe(orderId, PaymentRefundedV1.TYPE)).isEmpty();
        // sin marca: un replay desde la DLQ, con el gateway de vuelta, tiene que devolver el cobro
        assertThat(marcado(vencimiento.id())).isFalse();
    }

    // ---------- fixtures ----------

    /** Cobra por el camino real y espera a que comitee. */
    private EventEnvelope<InventoryReservedV1> cobrar(UUID orderId, String importe) {
        EventEnvelope<InventoryReservedV1> reserva = unaReserva(orderId, importe);
        publicar(reserva);
        esperarEventoEnOutbox(orderId, PaymentSucceededV1.TYPE);
        return reserva;
    }

    private static EventEnvelope<InventoryReservedV1> unaReserva(UUID orderId, String importe) {
        InventoryReservedV1 data = new InventoryReservedV1(
                orderId,
                UUID.randomUUID(),
                List.of(new InventoryReservedV1.Line("SKU-1", 1)),
                new BigDecimal(importe),
                "EUR");
        return EventEnvelope.of("/orderflow/test", "order/" + orderId, data, null, null, "00-trazareserva-01");
    }

    /** El order.timed_out.v1 que emitiría order-service al vencer la saga. */
    private static EventEnvelope<OrderTimedOutV1> vencimientoDe(UUID orderId, String correlationId) {
        return EventEnvelope.of(
                "/orderflow/test",
                "order/" + orderId,
                new OrderTimedOutV1(orderId, Instant.now()),
                correlationId,
                // el vencimiento no lo causa ningún evento: lo dispara el reloj
                null,
                "00-trazavencimiento-01");
    }

    /** El mismo cerrojo que toman el cobro y el vencimiento, en una transacción del test. */
    private static void tomarElCerrojoDeLaOrden(Connection conexion, UUID orderId) throws SQLException {
        try (PreparedStatement cerrojo = conexion.prepareStatement("SELECT pg_advisory_xact_lock(?)")) {
            cerrojo.setLong(1, PostgresAdvisoryOrderLock.keyOf(orderId));
            cerrojo.execute();
        }
    }

    /** Lo que escribiría un cobro autorizado, sin comitear. */
    private static UUID cobrarSinComitear(Connection conexion, UUID orderId) throws SQLException {
        UUID paymentId = UUID.randomUUID();
        try (PreparedStatement fila = conexion.prepareStatement(
                "INSERT INTO payment (id, order_id, amount, currency, status, authorization_code, created_at) "
                        + "VALUES (?, ?, ?, 'EUR', 'SUCCEEDED', 'AUTH-TEST', now())")) {
            fila.setObject(1, paymentId);
            fila.setObject(2, orderId);
            fila.setBigDecimal(3, new BigDecimal(IMPORTE_CORRECTO));
            fila.executeUpdate();
        }
        return paymentId;
    }

    /** Lo que escribiría el vencimiento de una orden sin cobro, sin comitear. */
    private static void dejarLapidaSinComitear(Connection conexion, UUID orderId) throws SQLException {
        try (PreparedStatement fila =
                conexion.prepareStatement("INSERT INTO timed_out_order (order_id, timed_out_at) VALUES (?, now())")) {
            fila.setObject(1, orderId);
            fila.executeUpdate();
        }
    }

    /** Publica al exchange de negocio igual que lo haría el publicador del outbox. */
    private <T extends EventData> void publicar(EventEnvelope<T> sobre) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setMessageId(sobre.id());
        props.setType(sobre.type());
        rabbit.send(
                OrderflowTopology.EXCHANGE_EVENTS,
                sobre.type(),
                new Message(EventJson.toJson(sobre).getBytes(StandardCharsets.UTF_8), props));
    }

    // ---------- consultas ----------

    /** Si alguna sesión de la base está esperando un cerrojo consultivo. */
    private boolean alguienEsperaUnCerrojoConsultivo() {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                        + "AND wait_event_type = 'Lock' AND wait_event = 'advisory'",
                Integer.class);
        return n != null && n > 0;
    }

    /**
     * Llamadas que el circuito dejó pasar al gateway desde que se cerró en {@link #estadoLimpio}.
     * Cuenta cobros y devoluciones: los dos pasan por el mismo circuito.
     */
    private int llamadasAlGateway() {
        return circuito.getMetrics().getNumberOfBufferedCalls();
    }

    private UUID idDelCobro(UUID orderId) {
        return jdbc.queryForObject("SELECT id FROM payment WHERE order_id = ?", UUID.class, orderId);
    }

    private int cobrosDe(UUID orderId) {
        Integer n = jdbc.queryForObject("SELECT count(*) FROM payment WHERE order_id = ?", Integer.class, orderId);
        return n != null ? n : 0;
    }

    private int devolucionesDe(UUID orderId) {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM refund r JOIN payment p ON p.id = r.payment_id WHERE p.order_id = ?",
                Integer.class,
                orderId);
        return n != null ? n : 0;
    }

    private boolean hayLapida(UUID orderId) {
        Integer n =
                jdbc.queryForObject("SELECT count(*) FROM timed_out_order WHERE order_id = ?", Integer.class, orderId);
        return n != null && n == 1;
    }

    private List<JsonNode> eventosDe(UUID orderId, String type) {
        return outbox.rowsOf(orderId.toString()).stream()
                .filter(fila -> type.equals(fila.get("event_type")))
                .map(fila -> leerJson(fila.get("payload").toString()))
                .toList();
    }

    private JsonNode esperarEventoEnOutbox(UUID orderId, String type) {
        Awaitility.await("evento " + type + " en el outbox de la orden " + orderId)
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> assertThat(eventosDe(orderId, type))
                        .as("filas de outbox de la orden: %s", outbox.rowsOf(orderId.toString()))
                        .isNotEmpty());
        return eventosDe(orderId, type).get(0);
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
}
