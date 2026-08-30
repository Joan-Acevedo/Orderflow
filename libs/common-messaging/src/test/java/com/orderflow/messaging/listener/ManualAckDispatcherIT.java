package com.orderflow.messaging.listener;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.TestConstructor;

import com.orderflow.testing.AbstractIntegrationTest;
import com.rabbitmq.client.Channel;

/**
 * Invariante 3 contra un broker real: el mensaje que se procesa bien se confirma y desaparece;
 * el que falla sale a la DLQ <b>y no vuelve a la cola</b>.
 *
 * <p>Ese "no vuelve" es la mitad que importa. Con requeue, una excepción persistente reentrega
 * el mismo mensaje para siempre a máxima velocidad: la cola nunca vacía, el consumidor nunca
 * avanza y el fallo se ve como un pico de CPU, no como un mensaje roto. Por eso el test cuenta
 * las entregas y exige exactamente una.
 */
@SpringBootTest(
        properties = {
            "spring.rabbitmq.listener.simple.acknowledge-mode=manual",
            "spring.rabbitmq.listener.simple.default-requeue-rejected=false",
            "orderflow.topology.declare=false" // este test monta su propia cola aislada
        })
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class ManualAckDispatcherIT extends AbstractIntegrationTest {

    private static final String EXCHANGE = "orderflow.test.ack";
    private static final String COLA = "q.test.ack";
    private static final String DLQ = "q.test.ack.dlq";
    private static final Duration ESPERA = Duration.ofSeconds(15);

    /** Cuerpos recibidos, en orden. Compartido: el listener vive en el contexto de Spring. */
    static final ConcurrentLinkedQueue<String> ENTREGAS = new ConcurrentLinkedQueue<>();

    @TestConfiguration
    static class ColaDePrueba {

        @Bean
        DirectExchange exchangeDePrueba() {
            return new DirectExchange(EXCHANGE, true, false);
        }

        @Bean
        Queue colaDePrueba() {
            return QueueBuilder.durable(COLA)
                    .withArguments(Map.of("x-dead-letter-exchange", EXCHANGE, "x-dead-letter-routing-key", DLQ))
                    .build();
        }

        @Bean
        Queue dlqDePrueba() {
            return QueueBuilder.durable(DLQ).build();
        }

        /**
         * Declarables y no {@code List<Binding>}: RabbitAdmin solo declara automáticamente
         * beans de tipo Queue, Exchange, Binding o Declarables. Con una lista, los bindings no
         * se crean, el exchange descarta el mensaje y el listener no recibe nada.
         */
        @Bean
        Declarables bindingsDePrueba(DirectExchange exchangeDePrueba, Queue colaDePrueba, Queue dlqDePrueba) {
            return new Declarables(
                    BindingBuilder.bind(colaDePrueba).to(exchangeDePrueba).with(COLA),
                    BindingBuilder.bind(dlqDePrueba).to(exchangeDePrueba).with(DLQ));
        }

        /** Falla con el cuerpo "boom" y procesa bien cualquier otro. */
        @Bean
        ListenerDePrueba listenerDePrueba(ManualAckDispatcher dispatcher) {
            return new ListenerDePrueba(dispatcher);
        }
    }

    static class ListenerDePrueba {

        private final ManualAckDispatcher dispatcher;

        ListenerDePrueba(ManualAckDispatcher dispatcher) {
            this.dispatcher = dispatcher;
        }

        @RabbitListener(queues = COLA)
        public void onMessage(Message message, Channel channel) throws java.io.IOException {
            dispatcher.dispatch("test.ack", message, channel, m -> {
                String cuerpo = new String(m.getBody(), StandardCharsets.UTF_8);
                ENTREGAS.add(cuerpo);
                if ("boom".equals(cuerpo)) {
                    throw new IllegalStateException("fallo persistente de prueba");
                }
            });
        }
    }

    private final RabbitTemplate rabbit;
    private final RabbitAdmin admin;

    ManualAckDispatcherIT(RabbitTemplate rabbit) {
        this.rabbit = rabbit;
        this.admin = new RabbitAdmin(rabbit.getConnectionFactory());
    }

    @BeforeEach
    void estadoLimpio() {
        admin.purgeQueue(COLA);
        admin.purgeQueue(DLQ);
        ENTREGAS.clear();
    }

    private void publicar(String cuerpo) {
        MessageProperties props = new MessageProperties();
        props.setMessageId(cuerpo);
        rabbit.send(EXCHANGE, COLA, new Message(cuerpo.getBytes(StandardCharsets.UTF_8), props));
    }

    private int mensajesEn(String cola) {
        return admin.getQueueInfo(cola).getMessageCount();
    }

    @Test
    void dispatch_conManejadorQueTermina_confirmaElMensajeYLaColaQuedaVacia() {
        publicar("ok");

        Awaitility.await("el mensaje se procesa")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(200))
                .untilAsserted(() -> assertThat(ENTREGAS).containsExactly("ok"));

        // confirmado: ni sigue en la cola ni ha caído a la DLQ
        Awaitility.await("la cola queda vacía")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(200))
                .untilAsserted(() -> assertThat(mensajesEn(COLA)).isZero());
        assertThat(mensajesEn(DLQ)).isZero();
    }

    @Test
    void dispatch_conManejadorQueFalla_mandaElMensajeALaDlqYNoLoReentrega() {
        publicar("boom");

        Awaitility.await("el mensaje fallido aterriza en la DLQ")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(200))
                .untilAsserted(() -> assertThat(mensajesEn(DLQ)).isEqualTo(1));

        assertThat(mensajesEn(COLA)).isZero();
        // UNA entrega, no un bucle: es lo que compra el default-requeue-rejected en false
        assertThat(ENTREGAS).containsExactly("boom");
    }

    @Test
    void dispatch_conUnMensajeRotoDelante_noBloqueaAlSiguiente() {
        publicar("boom");
        publicar("ok");

        Awaitility.await("ambos mensajes se procesan")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(200))
                .untilAsserted(() -> assertThat(ENTREGAS).containsExactlyInAnyOrder("boom", "ok"));

        assertThat(mensajesEn(DLQ)).isEqualTo(1);
        assertThat(mensajesEn(COLA)).isZero();
    }
}
