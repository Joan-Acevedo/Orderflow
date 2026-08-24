package com.orderflow.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestConstructor;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.orderflow.events.EventEnvelope;
import com.orderflow.events.OrderCreatedV1;

/**
 * RF-03: dos publicadores concurrentes sobre el mismo outbox no duplican trabajo.
 * FOR UPDATE SKIP LOCKED reparte lotes disjuntos: cada evento llega exactamente una vez
 * (en operación sana; el at-least-once solo aparece si un confirm se pierde).
 */
@SpringBootTest(
        properties = {
            "spring.sql.init.mode=always",
            "spring.rabbitmq.publisher-confirm-type=simple",
            "orderflow.outbox.publisher.enabled=false"
        })
@Testcontainers
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class OutboxPublisherConcurrencyIT {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:17-alpine");

    @Container
    @ServiceConnection
    static RabbitMQContainer rabbitmq = new RabbitMQContainer("rabbitmq:4.3-management-alpine");

    private static final String EXCHANGE = "orderflow.events";
    private static final String QUEUE = "q.test.concurrencia";
    private static final int TOTAL_EVENTOS = 60;

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final RabbitTemplate rabbit;
    private final OutboxAppender appender;

    OutboxPublisherConcurrencyIT(
            JdbcTemplate jdbc, TransactionTemplate tx, RabbitTemplate rabbit, OutboxAppender appender) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.rabbit = rabbit;
        this.appender = appender;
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

    @Test
    void dosPublicadoresConcurrentes_publicanTodoExactamenteUnaVez() throws Exception {
        for (int i = 0; i < TOTAL_EVENTOS; i++) {
            EventEnvelope<OrderCreatedV1> envelope = unEvento();
            tx.executeWithoutResult(s -> appender.append(envelope, "order", envelope.subject()));
        }
        // lotes pequeños para forzar varias rondas concurrentes sobre las mismas filas
        OutboxPublisher a = publisherConLote(7);
        OutboxPublisher b = publisherConLote(7);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        java.time.Instant deadline = java.time.Instant.now().plusSeconds(60);
        try {
            while (pendientes() > 0) {
                // el loop entero tiene deadline: si un confirm falla y la fila entra en
                // backoff, el test debe FALLAR con mensaje claro, no colgarse girando
                assertThat(java.time.Instant.now())
                        .as("el drenaje concurrente no convergió en 60 s; pendientes=%s", pendientes())
                        .isBefore(deadline);
                Future<Integer> fa = pool.submit(a::publishPendingBatch);
                Future<Integer> fb = pool.submit(b::publishPendingBatch);
                fa.get(30, TimeUnit.SECONDS);
                fb.get(30, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        Set<String> messageIds = new HashSet<>();
        int recibidos = 0;
        Message m;
        while ((m = rabbit.receive(QUEUE, 2_000)) != null) {
            recibidos++;
            messageIds.add(m.getMessageProperties().getMessageId());
        }

        // exactamente una entrega por evento: ni pérdidas ni duplicados entre publicadores
        assertThat(recibidos).isEqualTo(TOTAL_EVENTOS);
        assertThat(messageIds).hasSize(TOTAL_EVENTOS);
        assertThat(pendientes()).isZero();
    }

    private OutboxPublisher publisherConLote(int batchSize) {
        return new OutboxPublisher(
                jdbc,
                tx,
                rabbit,
                new OutboxProperties(null, EXCHANGE, batchSize, Duration.ofSeconds(5), Duration.ofMinutes(5)));
    }

    private EventEnvelope<OrderCreatedV1> unEvento() {
        UUID orderId = UUID.randomUUID();
        OrderCreatedV1 data = new OrderCreatedV1(
                orderId,
                UUID.randomUUID(),
                List.of(new OrderCreatedV1.Line("SKU-1", 1, new BigDecimal("10.00"))),
                new BigDecimal("10.00"),
                "EUR");
        return EventEnvelope.of("/orderflow/test", "order/" + orderId, data, null, null, null);
    }

    private int pendientes() {
        Integer n = jdbc.queryForObject("SELECT count(*) FROM outbox_event WHERE published_at IS NULL", Integer.class);
        return n != null ? n : 0;
    }
}
