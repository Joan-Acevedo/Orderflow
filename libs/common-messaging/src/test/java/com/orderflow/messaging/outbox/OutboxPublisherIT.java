package com.orderflow.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.connection.ChannelProxy;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestConstructor;
import org.springframework.transaction.support.TransactionTemplate;

import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.testing.AbstractIntegrationTest;
import com.rabbitmq.client.Channel;

/**
 * RF-02: el publicador drena outbox_event con publisher confirms; el fallo deja la fila
 * pendiente con backoff, nunca la pierde.
 */
@SpringBootTest(
        properties = {
            "spring.sql.init.mode=always",
            "spring.rabbitmq.publisher-confirm-type=simple",
            "orderflow.outbox.publisher.enabled=false" // los tests drenan a mano, sin loop
        })
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class OutboxPublisherIT extends AbstractIntegrationTest {

    private static final String EXCHANGE = "orderflow.events";
    private static final String QUEUE = "q.test.order-created";

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final RabbitTemplate rabbit;
    private final OutboxAppender appender;

    OutboxPublisherIT(JdbcTemplate jdbc, TransactionTemplate tx, RabbitTemplate rabbit, OutboxAppender appender) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.rabbit = rabbit;
        this.appender = appender;
    }

    private OutboxPublisher publisher(String exchange) {
        return publisher(exchange, rabbit);
    }

    private OutboxPublisher publisher(String exchange, RabbitTemplate template) {
        return new OutboxPublisher(
                jdbc,
                tx,
                template,
                new OutboxProperties(null, exchange, 100, Duration.ofSeconds(5), Duration.ofMinutes(5)),
                OutboxTracing.NOOP);
    }

    @BeforeEach
    void topologiaLimpia() {
        RabbitAdmin admin = new RabbitAdmin(rabbit.getConnectionFactory());
        TopicExchange exchange = new TopicExchange(EXCHANGE, true, false);
        Queue queue = new Queue(QUEUE, true);
        admin.declareExchange(exchange);
        admin.declareQueue(queue);
        admin.declareBinding(BindingBuilder.bind(queue).to(exchange).with(OrderCreatedV1.TYPE));
        admin.purgeQueue(QUEUE);
        jdbc.update("DELETE FROM outbox_event");
    }

    private EventEnvelope<OrderCreatedV1> unEvento() {
        UUID orderId = UUID.randomUUID();
        OrderCreatedV1 data = new OrderCreatedV1(
                orderId,
                UUID.randomUUID(),
                List.of(new OrderCreatedV1.Line("SKU-1", 1, new BigDecimal("10.00"))),
                new BigDecimal("10.00"),
                "EUR");
        return EventEnvelope.of("/orderflow/test", "order/" + orderId, data, null, null, "00-abc-def-01");
    }

    private void appendEnTx(EventEnvelope<OrderCreatedV1> envelope) {
        tx.executeWithoutResult(s -> appender.append(envelope, "order", envelope.subject()));
    }

    @Test
    void publishPendingBatch_conEventosPendientes_publicaConConfirmYMarcaPublishedAt() throws Exception {
        EventEnvelope<OrderCreatedV1> envelope = unEvento();
        appendEnTx(envelope);

        int publicados = publisher(EXCHANGE).publishPendingBatch();

        assertThat(publicados).isEqualTo(1);
        assertThat(pendientes()).isZero();

        Message recibido = rabbit.receive(QUEUE, 5_000);
        assertThat(recibido).isNotNull();
        // message_id AMQP = id CloudEvents: la clave de deduplicación del consumidor
        assertThat(recibido.getMessageProperties().getMessageId()).isEqualTo(envelope.id());
        // los headers guardados viajan con el mensaje. El contexto de traza no: lo restaura el
        // publicador como padre de su span (OutboxTracePropagationIT, ADR-020)
        assertThat(recibido.getMessageProperties().getHeader("correlationid").toString())
                .isEqualTo(envelope.correlationId());
        // el sobre trae un traceparent, pero no se usa para trazar, y sin trazado no hay otro que poner
        assertThat(recibido.getMessageProperties().getHeaders()).doesNotContainKey("traceparent");
        // igualdad semántica: jsonb normaliza el texto (orden de claves) al guardarlo
        assertThat(EventJson.mapper().readTree(recibido.getBody()))
                .isEqualTo(EventJson.mapper().readTree(EventJson.toJson(envelope)));
    }

    @Test
    void publishPendingBatch_haciaExchangeInexistente_dejaLaFilaConBackoffYNoLaPierde() {
        appendEnTx(unEvento());

        int publicados = publisher("no.existe").publishPendingBatch();

        assertThat(publicados).isZero();
        var fila = jdbc.queryForMap("SELECT attempts, last_error, published_at FROM outbox_event");
        assertThat(fila.get("published_at")).isNull();
        assertThat(fila.get("attempts")).isEqualTo(1);
        assertThat(fila.get("last_error").toString()).isNotBlank();
        // next_attempt_at en el futuro ⇒ el poll (next_attempt_at <= now()) no la re-toma
        // hasta que venza el backoff; se aserta el dato, no una segunda pasada sensible al reloj
        OffsetDateTime nextAttempt =
                jdbc.queryForObject("SELECT next_attempt_at FROM outbox_event", OffsetDateTime.class);
        assertThat(nextAttempt.toInstant()).isAfter(Instant.now());
    }

    /**
     * La misma publicación rechazada que arriba, pero forzando el orden que la hacía peligrosa: el
     * broker cierra el canal ANTES de que el publicador espere el confirm. Sin forzarlo depende de
     * quién llegue primero, y así fue como se descubrió: un fallo intermitente en CI.
     */
    @Test
    void publishPendingBatch_siElCanalSeCierraAntesDeEsperarElConfirm_noDaElEventoPorPublicado() {
        appendEnTx(unEvento());
        RabbitTemplate conCierreTrasEnviar = new RabbitTemplate(rabbit.getConnectionFactory()) {
            @Override
            public void send(String exchange, String routingKey, Message message) {
                Channel canal = execute(proxy -> ((ChannelProxy) proxy).getTargetChannel());
                super.send(exchange, routingKey, message);
                Awaitility.await("el broker cierra el canal")
                        .atMost(Duration.ofSeconds(10))
                        .pollInterval(Duration.ofMillis(20))
                        .until(() -> !canal.isOpen());
            }
        };

        int publicados = publisher("no.existe", conCierreTrasEnviar).publishPendingBatch();

        assertThat(publicados).isZero();
        assertThat(pendientes()).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT last_error FROM outbox_event", String.class))
                .as("el motivo del rechazo queda guardado")
                .contains("no.existe");
    }

    @Test
    void append_sinTransaccionActiva_lanzaExcepcion() {
        // invariante 1: el evento comitea con el efecto de negocio o no se escribe
        assertThatIllegalStateException()
                .isThrownBy(() -> appender.append(unEvento(), "order", "order/x"))
                .withMessageContaining("transacción");
    }

    @Test
    void backoffSeconds_creceExponencialYQuedaAcotado() {
        assertThat(OutboxPublisher.backoffSeconds(1, Duration.ofMinutes(5))).isEqualTo(2);
        assertThat(OutboxPublisher.backoffSeconds(3, Duration.ofMinutes(5))).isEqualTo(8);
        assertThat(OutboxPublisher.backoffSeconds(20, Duration.ofMinutes(5))).isEqualTo(300);
    }

    private int pendientes() {
        Integer n = jdbc.queryForObject("SELECT count(*) FROM outbox_event WHERE published_at IS NULL", Integer.class);
        return n != null ? n : 0;
    }
}
