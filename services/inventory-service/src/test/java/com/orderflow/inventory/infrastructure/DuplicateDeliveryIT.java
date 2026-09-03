package com.orderflow.inventory.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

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

import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.testing.AbstractIntegrationTest;
import com.orderflow.testing.OutboxProbe;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.search.Search;

/**
 * RNF-02 / RF-06, y uno de los cinco tests que sostienen el repo (docs/PLAN.md §7.2): el mismo
 * mensaje entregado 50 veces en paralelo produce <b>un solo efecto</b>.
 *
 * <p>No es un escenario rebuscado. El outbox garantiza at-least-once a propósito: si el
 * publisher confirm no llega, la fila queda pendiente y el evento se publica otra vez. El
 * broker también reentrega cuando un consumidor muere sin hacer ack. La duplicación no se
 * evita: se absorbe, y esto es la prueba de que se absorbe.
 *
 * <p>Las 50 entregas se sueltan a la vez contra un consumidor con concurrencia real, así que
 * varios hilos compiten por la misma marca de {@code processed_message}. La exclusión la
 * resuelve el {@code ON CONFLICT} de Postgres; aquí solo se comprueba el resultado: una reserva,
 * un evento de salida, el stock descontado una vez y 49 duplicados contados en la métrica.
 */
@SpringBootTest(properties = "orderflow.outbox.publisher.enabled=false")
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class DuplicateDeliveryIT extends AbstractIntegrationTest {

    private static final int ENTREGAS = 50;
    private static final String CONSUMER = "inventory.order-created";
    private static final String COLA = OrderflowTopology.QUEUE_INVENTORY_ORDER_CREATED;
    private static final String DLQ = OrderflowTopology.deadLetterQueueOf(COLA);
    private static final Duration ESPERA = Duration.ofSeconds(60);

    private final RabbitTemplate rabbit;
    private final JdbcTemplate jdbc;
    private final MeterRegistry meters;
    private final RabbitAdmin admin;
    private final OutboxProbe outbox;

    DuplicateDeliveryIT(RabbitTemplate rabbit, JdbcTemplate jdbc, MeterRegistry meters) {
        this.rabbit = rabbit;
        this.jdbc = jdbc;
        this.meters = meters;
        this.admin = new RabbitAdmin(rabbit.getConnectionFactory());
        this.outbox = new OutboxProbe(jdbc);
    }

    @BeforeEach
    void estadoLimpio() {
        admin.purgeQueue(COLA);
        admin.purgeQueue(DLQ);
        jdbc.update("DELETE FROM stock_reservation");
        jdbc.update("DELETE FROM outbox_event");
        jdbc.update("DELETE FROM processed_message");
    }

    private double contador(String result) {
        Search busqueda = meters.find(IdempotentHandler.METRIC_PROCESSED)
                .tag("consumer", CONSUMER)
                .tag("result", result);
        return busqueda.counter() != null ? busqueda.counter().count() : 0;
    }

    @Test
    void mismoMessageId_entregado50VecesEnParalelo_produceUnSoloEfectoY49Duplicados() throws Exception {
        String sku = "SKU-DUP-" + UUID.randomUUID().toString().substring(0, 8);
        jdbc.update("INSERT INTO stock_item (sku, available, reserved) VALUES (?, 100, 0)", sku);
        UUID orderId = UUID.randomUUID();
        EventEnvelope<OrderCreatedV1> orden = unaOrden(orderId, sku, 3);
        String cuerpo = EventJson.toJson(orden);
        double okAntes = contador(IdempotentHandler.RESULT_OK);
        double duplicadosAntes = contador(IdempotentHandler.RESULT_DUPLICATE);

        publicarEnParalelo(orden.type(), orden.id(), cuerpo);

        // El criterio de "ya está todo procesado" es la métrica, no un sleep: cuando el
        // consumidor ha visto las 50 entregas, el reparto entre efecto y duplicados es final.
        Awaitility.await("las %d entregas llegan al consumidor".formatted(ENTREGAS))
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> assertThat(contador(IdempotentHandler.RESULT_OK)
                                - okAntes
                                + contador(IdempotentHandler.RESULT_DUPLICATE)
                                - duplicadosAntes)
                        .isEqualTo(ENTREGAS));

        assertThat(contador(IdempotentHandler.RESULT_OK) - okAntes)
                .as("una sola entrega produce efecto")
                .isEqualTo(1);
        assertThat(contador(IdempotentHandler.RESULT_DUPLICATE) - duplicadosAntes)
                .as("las otras %d se detectan como duplicadas", ENTREGAS - 1)
                .isEqualTo(ENTREGAS - 1);

        // Y el efecto de negocio, que es lo que de verdad importa:
        assertThat(reservasDe(orderId)).as("una sola reserva").isEqualTo(1);
        assertThat(jdbc.queryForMap("SELECT available, reserved FROM stock_item WHERE sku = ?", sku))
                .as("el stock se descuenta una vez, no 50")
                .containsEntry("available", 97)
                .containsEntry("reserved", 3);
        assertThat(outbox.rowsOf(orderId.toString()))
                .as("un solo inventory.reserved.v1 en el outbox")
                .singleElement()
                .satisfies(fila -> assertThat(fila).containsEntry("event_type", InventoryReservedV1.TYPE));
        // un duplicado no es un error: se hace ack, no se manda a la DLQ
        assertThat(enLaDlq()).isZero();
    }

    /**
     * Suelta las {@value #ENTREGAS} publicaciones a la vez. Publicar en bucle desde un hilo
     * también las entregaría todas, pero el solapamiento real entre consumidores —que es lo que
     * pone a prueba el ON CONFLICT— se consigue mejor si entran juntas.
     */
    private void publicarEnParalelo(String type, String messageId, String cuerpo) throws Exception {
        CountDownLatch salida = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            List<Future<?>> lanzadas = new ArrayList<>();
            for (int i = 0; i < ENTREGAS; i++) {
                lanzadas.add(pool.submit(() -> {
                    salida.await();
                    publicar(type, messageId, cuerpo);
                    return null;
                }));
            }
            salida.countDown();
            for (Future<?> lanzada : lanzadas) {
                lanzada.get();
            }
        }
    }

    /** Publica al exchange de negocio igual que lo haría el publicador del outbox. */
    private void publicar(String type, String messageId, String cuerpo) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        // el MISMO message_id en las 50: es la clave de deduplicación
        props.setMessageId(messageId);
        props.setType(type);
        rabbit.send(
                OrderflowTopology.EXCHANGE_EVENTS, type, new Message(cuerpo.getBytes(StandardCharsets.UTF_8), props));
    }

    private static EventEnvelope<OrderCreatedV1> unaOrden(UUID orderId, String sku, int qty) {
        OrderCreatedV1 data = new OrderCreatedV1(
                orderId,
                UUID.randomUUID(),
                List.of(new OrderCreatedV1.Line(sku, qty, new BigDecimal("10.00"))),
                new BigDecimal("10.00").multiply(BigDecimal.valueOf(qty)),
                "EUR");
        return EventEnvelope.of("/orderflow/test", "order/" + orderId, data, null, null, null);
    }

    private int reservasDe(UUID orderId) {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM stock_reservation WHERE order_id = ?", Integer.class, orderId);
        return n != null ? n : 0;
    }

    private int enLaDlq() {
        QueueInformation info = admin.getQueueInfo(DLQ);
        assertThat(info)
                .as("la DLQ %s no existe: la topología no se declaró", DLQ)
                .isNotNull();
        return info.getMessageCount();
    }
}
