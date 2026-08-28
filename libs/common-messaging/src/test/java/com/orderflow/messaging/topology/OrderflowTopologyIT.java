package com.orderflow.messaging.topology;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.amqp.AmqpIOException;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.context.TestConstructor;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * La topología se declara sola al arrancar y los bindings enrutan lo que dice §2.5.
 *
 * <p>Un binding ausente descarta el mensaje EN SILENCIO: es la causa número uno de "el evento
 * no llega". Este test publica con cada routing key real y comprueba dónde aterriza.
 */
@SpringBootTest(properties = {"spring.sql.init.mode=always", "orderflow.outbox.publisher.enabled=false"})
@Testcontainers
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class OrderflowTopologyIT {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:17-alpine");

    @Container
    @ServiceConnection
    static RabbitMQContainer rabbitmq = new RabbitMQContainer("rabbitmq:4.3-management-alpine");

    private static final List<String> COLAS_DE_TRABAJO = List.of(
            OrderflowTopology.QUEUE_INVENTORY_ORDER_CREATED,
            OrderflowTopology.QUEUE_PAYMENT_INVENTORY_RESERVED,
            OrderflowTopology.QUEUE_ORDER_SAGA,
            OrderflowTopology.QUEUE_NOTIFICATION_ORDER);

    private final RabbitTemplate rabbit;
    private final RabbitAdmin admin;

    OrderflowTopologyIT(RabbitTemplate rabbit) {
        this.rabbit = rabbit;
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
        "inventory.reserved.v1,          q.payment.inventory-reserved",
        "inventory.reserved.v1,          q.order.saga",
        "inventory.reservation_failed.v1,q.order.saga",
        "inventory.released.v1,          q.order.saga",
        "payment.succeeded.v1,           q.order.saga",
        "payment.failed.v1,              q.order.saga",
        "order.created.v1,               q.notification.order",
        "order.confirmed.v1,             q.notification.order",
        "order.cancelled.v1,             q.notification.order",
    })
    void publicar_conUnaRoutingKeyDelCatalogo_llegaALaColaQueLaEspera(String routingKey, String colaEsperada) {
        rabbit.convertAndSend(OrderflowTopology.EXCHANGE_EVENTS, routingKey, "payload");

        assertThat(rabbit.receive(colaEsperada, 5_000))
                .as("%s debía llegar a %s", routingKey, colaEsperada)
                .isNotNull();
    }

    @ParameterizedTest
    @CsvSource({
        // inventory solo reserva y compensa: no le interesa el resto del ciclo de la orden
        "order.confirmed.v1,    q.inventory.order-created",
        "inventory.reserved.v1, q.inventory.order-created",
        // payment arranca solo con la reserva confirmada
        "order.created.v1,      q.payment.inventory-reserved",
        "payment.succeeded.v1,  q.payment.inventory-reserved",
        // la saga agrega inventory.* y payment.*, no sus propios eventos de orden
        "order.created.v1,      q.order.saga",
    })
    void publicar_conUnaRoutingKeyAjena_noLlegaAEsaCola(String routingKey, String colaAjena) {
        rabbit.convertAndSend(OrderflowTopology.EXCHANGE_EVENTS, routingKey, "payload");

        assertThat(rabbit.receive(colaAjena, 500))
                .as("%s NO debía llegar a %s", routingKey, colaAjena)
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

    @Test
    void redeclararUnaColaDeTrabajoSinLosArgumentosDeDeadLetter_falla() {
        // Por esto los argumentos de dead-letter van desde la tarea 1.7 y no se añaden en la 3.3:
        // los argumentos de una cola durable son inmutables una vez declarada.
        assertThatExceptionOfType(AmqpIOException.class)
                .isThrownBy(() -> admin.declareQueue(
                        QueueBuilder.durable(OrderflowTopology.QUEUE_ORDER_SAGA).build()));
    }
}
