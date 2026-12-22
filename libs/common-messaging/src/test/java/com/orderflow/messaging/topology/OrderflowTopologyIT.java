package com.orderflow.messaging.topology;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.FieldSource;
import org.springframework.amqp.AmqpIOException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestConstructor;

import com.orderflow.messaging.retry.RetryProperties;
import com.orderflow.testing.AbstractIntegrationTest;

/**
 * La topología se declara sola al arrancar y los bindings enrutan lo que dice §2.5.
 *
 * <p>Un binding ausente descarta el mensaje EN SILENCIO: es la causa número uno de "el evento
 * no llega". Este test publica con cada routing key real y comprueba dónde aterriza.
 */
@SpringBootTest(properties = {"spring.sql.init.mode=always", "orderflow.outbox.publisher.enabled=false"})
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class OrderflowTopologyIT extends AbstractIntegrationTest {

    private static final List<String> COLAS_DE_TRABAJO = List.of(
            OrderflowTopology.QUEUE_INVENTORY_ORDER_CREATED,
            OrderflowTopology.QUEUE_PAYMENT_INVENTORY_RESERVED,
            OrderflowTopology.QUEUE_ORDER_SAGA,
            OrderflowTopology.QUEUE_NOTIFICATION_ORDER);

    private final RabbitTemplate rabbit;
    private final RabbitAdmin admin;
    private final RetryProperties retry;

    OrderflowTopologyIT(RabbitTemplate rabbit, RetryProperties retry) {
        this.rabbit = rabbit;
        this.retry = retry;
        this.admin = new RabbitAdmin(rabbit.getConnectionFactory());
    }

    @BeforeEach
    void colasVacias() {
        COLAS_DE_TRABAJO.forEach(q -> {
            admin.purgeQueue(q);
            admin.purgeQueue(OrderflowTopology.deadLetterQueueOf(q));
        });
    }

    @Test
    void alArrancar_declaraLasCuatroColasDeTrabajoConSuDlq() {
        COLAS_DE_TRABAJO.forEach(cola -> {
            assertThat(admin.getQueueProperties(cola))
                    .as("falta la cola de trabajo %s", cola)
                    .isNotNull();
            assertThat(admin.getQueueProperties(OrderflowTopology.deadLetterQueueOf(cola)))
                    .as("falta la DLQ de %s", cola)
                    .isNotNull();
        });
    }

    @ParameterizedTest
    @CsvSource({
        "order.created.v1,               q.inventory.order-created",
        "payment.failed.v1,              q.inventory.order-created",
        "order.timed_out.v1,             q.inventory.order-created",
        "inventory.reserved.v1,          q.payment.inventory-reserved",
        "order.timed_out.v1,             q.payment.inventory-reserved",
        "inventory.reserved.v1,          q.order.saga",
        "inventory.reservation_failed.v1,q.order.saga",
        "inventory.released.v1,          q.order.saga",
        "payment.succeeded.v1,           q.order.saga",
        "payment.failed.v1,              q.order.saga",
        "payment.refunded.v1,            q.order.saga",
        "order.created.v1,               q.notification.order",
        "order.confirmed.v1,             q.notification.order",
        "order.cancelled.v1,             q.notification.order",
        "order.timed_out.v1,             q.notification.order",
    })
    void publicar_conUnaRoutingKeyDelCatalogo_llegaALaColaQueLaEspera(String routingKey, String colaEsperada) {
        rabbit.convertAndSend(OrderflowTopology.EXCHANGE_EVENTS, routingKey, "payload");

        assertThat(rabbit.receive(colaEsperada, 5_000))
                .as("%s debía llegar a %s", routingKey, colaEsperada)
                .isNotNull();
    }

    @ParameterizedTest
    @CsvSource({
        // ajena, cola, y una routing key que SÍ está bindeada a esa cola (el centinela)
        // inventory solo reserva y compensa: no le interesa el resto del ciclo de la orden
        "order.confirmed.v1,    q.inventory.order-created,    order.created.v1",
        "inventory.reserved.v1, q.inventory.order-created,    order.created.v1",
        // payment arranca solo con la reserva confirmada
        "order.created.v1,      q.payment.inventory-reserved, inventory.reserved.v1",
        "payment.succeeded.v1,  q.payment.inventory-reserved, inventory.reserved.v1",
        // payment no consume su propio reembolso
        "payment.refunded.v1,   q.payment.inventory-reserved, inventory.reserved.v1",
        // la saga agrega inventory.* y payment.*, no sus propios eventos de orden
        "order.created.v1,      q.order.saga,                 payment.succeeded.v1",
        // el timeout ya movió la orden al emitirse: si volviera por la saga, lo aplicaría dos veces
        "order.timed_out.v1,    q.order.saga,                 payment.succeeded.v1",
    })
    void publicar_conUnaRoutingKeyAjena_noLlegaAEsaCola(String ajena, String cola, String centinela) {
        // Nada de "espera 500 ms y comprueba que no llegó": eso pasa igual si el broker va
        // lento, es decir, falla hacia el verde justo en los casos que este test debe cazar.
        // Se publican los dos mensajes por el MISMO canal, así que el orden está garantizado:
        // si la ajena estuviera bindeada, llegaría ANTES que el centinela.
        rabbit.invoke(ops -> {
            ops.convertAndSend(OrderflowTopology.EXCHANGE_EVENTS, ajena, "AJENO");
            ops.convertAndSend(OrderflowTopology.EXCHANGE_EVENTS, centinela, "CENTINELA");
            return null;
        });

        Message primero = rabbit.receive(cola, 5_000);
        assertThat(primero)
                .as("el centinela %s debía llegar a %s", centinela, cola)
                .isNotNull();
        assertThat(new String(primero.getBody(), StandardCharsets.UTF_8))
                .as("%s NO debía enrutarse a %s", ajena, cola)
                .contains("CENTINELA");
        // y detrás del centinela tampoco hay nada
        assertThat(rabbit.receive(cola, 500))
                .as("%s NO debía enrutarse a %s", ajena, cola)
                .isNull();
    }

    @Test
    void rechazarUnMensaje_loEnviaALaDlqDeSuCola() {
        String cola = OrderflowTopology.QUEUE_INVENTORY_ORDER_CREATED;
        rabbit.convertAndSend(OrderflowTopology.EXCHANGE_EVENTS, "order.created.v1", "veneno");

        // reject sin requeue = lo que hace el listener con default-requeue-rejected: false
        rabbit.execute(channel -> {
            var entrega = channel.basicGet(cola, false);
            channel.basicReject(entrega.getEnvelope().getDeliveryTag(), false);
            return null;
        });

        assertThat(rabbit.receive(OrderflowTopology.deadLetterQueueOf(cola), 5_000))
                .as("el mensaje rechazado debía acabar en la DLQ, no perderse")
                .isNotNull();
    }

    @ParameterizedTest
    @FieldSource("COLAS_DE_TRABAJO")
    void esperarEnUnEscalon_devuelveElMensajeASuColaDeTrabajoYANingunaOtra(String cola) {
        assertThat(retry.tiers()).hasSize(4);
        for (Duration ttl : retry.tiers()) {
            String escalon = OrderflowTopology.retryQueueOf(cola, ttl);
            rabbit.convertAndSend(OrderflowTopology.EXCHANGE_RETRY, escalon, "payload");

            Message vuelta = rabbit.receive(cola, 5_000);
            assertThat(vuelta).as("%s debía volver a %s", escalon, cola).isNotNull();
            // lo escribe el broker al vencer el TTL: el mensaje esperó donde tenía que esperar
            assertThat(vuelta.getMessageProperties().getHeaders())
                    .containsAllEntriesOf(Map.of("x-last-death-queue", escalon, "x-last-death-reason", "expired"));
        }
        assertThat(COLAS_DE_TRABAJO)
                .allSatisfy(otra -> assertThat(admin.getQueueInfo(otra).getMessageCount())
                        .as(otra)
                        .isZero());
    }

    @Test
    void redeclararUnaColaDeTrabajoSinLosArgumentosDeDeadLetter_falla() {
        // Por esto los argumentos de dead-letter van desde la tarea 1.7 y no se añaden en la 3.3:
        // los argumentos de una cola durable son inmutables una vez declarada.
        assertThatExceptionOfType(AmqpIOException.class)
                .isThrownBy(() -> admin.declareQueue(
                        QueueBuilder.durable(OrderflowTopology.QUEUE_ORDER_SAGA).build()))
                // sin esto, un broker caído también satisfaría el test
                .withStackTraceContaining("PRECONDITION_FAILED");
    }
}
