package com.orderflow.messaging.retry;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.TestConstructor;

import com.orderflow.events.EventJson;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.testing.AbstractIntegrationTest;
import com.orderflow.testing.AmqpProbe;
import com.rabbitmq.client.Channel;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * RF-07 contra un broker real: un fallo transitorio espera fuera de la cola de trabajo, cada vez
 * más, y vuelve a ella; uno permanente no espera nada.
 *
 * <p>Por dónde pasó el mensaje se lee de {@code x-last-death-queue}, que lo escribe el broker al
 * vencer el TTL. La métrica y {@code x-retry-count} los escribe el código que se está probando:
 * solos, dirían que hubo escalones aunque el mensaje no hubiera pasado por ninguno.
 *
 * <p>Con {@code prefetch=1}, un original que no se confirme tras dejar su copia retiene al
 * consumidor y la siguiente entrega no llega. Contar mensajes en la cola no lo vería: el broker
 * solo cuenta los que están listos, no los entregados sin ack.
 */
@SpringBootTest(properties = "spring.rabbitmq.listener.simple.prefetch=1")
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class RetryTierIT extends AbstractIntegrationTest {

    private static final String COLA = "q.test.retry";
    private static final String DLQ = OrderflowTopology.deadLetterQueueOf(COLA);
    private static final String CONSUMER = "test.retry";
    private static final String TIPO = "test.retry.v1";

    private static final String FALLA_SIEMPRE = "falla-siempre";
    private static final String FALLA_DOS_VECES = "falla-dos-veces";
    private static final String JSON_ROTO = "{roto";

    private static final Duration ESPERA = Duration.ofSeconds(20);

    /** Lo que recibió el consumidor, en orden. Compartido: el listener vive en el contexto. */
    static final ConcurrentLinkedQueue<Message> ENTREGAS = new ConcurrentLinkedQueue<>();

    @TestConfiguration
    static class ColaDePrueba {

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        /** La misma función que declara las colas reales, sobre una que nadie más consume. */
        @Bean
        Declarables colaDeTrabajoDePrueba(RetryProperties retry) {
            return new Declarables(OrderflowTopology.workQueue(COLA, retry.tiers(), TIPO));
        }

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
            dispatcher.dispatch(CONSUMER, message, channel, m -> {
                ENTREGAS.add(m);
                switch (cuerpoDe(m)) {
                    case FALLA_SIEMPRE -> throw new IllegalStateException("fallo persistente de prueba");
                    case FALLA_DOS_VECES -> {
                        if (ENTREGAS.size() <= 2) {
                            throw new IllegalStateException("fallo pasajero de prueba");
                        }
                    }
                    case JSON_ROTO -> EventJson.readEnvelope(JSON_ROTO, OrderCreatedV1.class);
                    default -> {
                        // se procesa bien
                    }
                }
            });
        }
    }

    private final RabbitTemplate rabbit;
    private final AmqpAdmin admin;
    private final MeterRegistry meters;
    private final RetryProperties retry;
    private final AmqpProbe amqp;

    RetryTierIT(RabbitTemplate rabbit, AmqpAdmin admin, MeterRegistry meters, RetryProperties retry) {
        this.rabbit = rabbit;
        this.admin = admin;
        this.meters = meters;
        this.retry = retry;
        this.amqp = new AmqpProbe(rabbit);
    }

    @BeforeEach
    void estadoLimpio() {
        admin.purgeQueue(COLA);
        admin.purgeQueue(DLQ);
        escalones().forEach(admin::purgeQueue);
        ENTREGAS.clear();
        meters.clear();
    }

    // ---------- tests ----------

    @Test
    void dispatch_conUnFalloTransitorioQueNoMejora_recorreLosCuatroEscalonesEnOrdenYAcabaEnLaDlq() {
        publicar(FALLA_SIEMPRE, "msg-agotado");

        Message muerto = amqp.awaitMessageContaining(DLQ, FALLA_SIEMPRE, ESPERA);

        // la primera entrega no viene de ningún escalón; cada una de las siguientes, del suyo
        assertThat(ENTREGAS)
                .extracting(m -> m.getMessageProperties().getHeader("x-last-death-queue"))
                .containsExactly(
                        null,
                        COLA + ".retry.100ms",
                        COLA + ".retry.200ms",
                        COLA + ".retry.300ms",
                        COLA + ".retry.400ms");
        assertThat(ENTREGAS)
                .extracting(m -> m.getMessageProperties().getHeader(RetryScheduler.HEADER_RETRY_COUNT))
                .containsExactly(null, 1, 2, 3, 4);
        assertThat(muerto.getMessageProperties().getMessageId()).isEqualTo("msg-agotado");
        assertThat(List.of("100ms", "200ms", "300ms", "400ms"))
                .as("un reintento contado por escalón")
                .allSatisfy(escalon -> assertThat(reintentos(escalon)).isEqualTo(1));
        assertThat(mensajesEn(COLA)).isZero();
    }

    @Test
    void dispatch_conUnFalloPasajero_seProcesaAlVolverYNoLlegaALaDlq() {
        publicar(FALLA_DOS_VECES, "msg-pasajero");

        Awaitility.await("la tercera entrega se procesa")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(50))
                .untilAsserted(() -> assertThat(ENTREGAS).hasSize(3));

        esperarTodoVacio();
        assertThat(ENTREGAS).hasSize(3);
        assertThat(reintentos("100ms")).isEqualTo(1);
        assertThat(reintentos("200ms")).isEqualTo(1);
        assertThat(reintentos("300ms")).isZero();
    }

    @Test
    void dispatch_conUnFalloPermanente_vaALaDlqSinPasarPorNingunEscalon() {
        publicar(JSON_ROTO, "msg-roto");

        // x-retry-count=0: no vino de ningún escalón
        amqp.awaitDeadLetteredAtFirstAttempt(DLQ, "msg-roto", "permanent", ESPERA);

        assertThat(ENTREGAS).hasSize(1);
        // el dispatcher registra los escalones a cero con el primer mensaje del consumidor (ADR-021):
        // lo que no puede haber es un reintento contado
        assertThat(meters.find(RetryScheduler.METRIC_RETRY).counters().stream()
                        .mapToDouble(Counter::count)
                        .sum())
                .isZero();
    }

    @Test
    void schedule_laCopiaQueEspera_esElMismoMensajeYEsPersistente() {
        publicar(FALLA_DOS_VECES, "msg-copia");

        // hasta la última entrega, aunque se mire la segunda: una que llegara con el test ya
        // terminado se contaría en el siguiente
        Awaitility.await("la tercera entrega se procesa")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(50))
                .untilAsserted(() -> assertThat(ENTREGAS).hasSize(3));

        MessageProperties vuelta = List.copyOf(ENTREGAS).get(1).getMessageProperties();
        // message_id: la clave de deduplicación. type: por lo que despachan los consumidores, ya
        // que la routing key al volver es el nombre de la cola y no el tipo del evento
        assertThat(vuelta.getMessageId()).isEqualTo("msg-copia");
        assertThat(vuelta.getType()).isEqualTo(TIPO);
        assertThat(vuelta.getHeaders()).containsEntry("traceparent", "00-traza-de-prueba-01");
        // Spring vacía el modo de entrega al recibir: sin volver a ponerlo, la copia sería
        // transitoria y un reinicio del broker borraría lo que estuviera esperando diez minutos
        assertThat(vuelta.getReceivedDeliveryMode()).isEqualTo(MessageDeliveryMode.PERSISTENT);
        esperarTodoVacio();
    }

    @Test
    void dispatch_siFaltaLaColaDelEscalon_vaALaDlqEnVezDePerderse() {
        // sin cola, el broker descarta la copia y aun así la CONFIRMA: con el confirm a secas se
        // haría ack del original y el mensaje desaparecería
        admin.deleteQueue(escalones().getFirst());
        try {
            publicar(FALLA_SIEMPRE, "msg-sin-cola");

            amqp.awaitDeadLetteredAtFirstAttempt(DLQ, "msg-sin-cola", "retry-unavailable", ESPERA);
            assertThat(ENTREGAS).hasSize(1);
            assertThat(reintentos("100ms")).isZero();
        } finally {
            admin.initialize();
        }
    }

    @Test
    void dispatch_siFaltaElExchangeDeRetry_vaALaDlqEnVezDePerderse() {
        // publicar a un exchange inexistente cierra el canal en vez de rechazar el mensaje
        admin.deleteExchange(OrderflowTopology.EXCHANGE_RETRY);
        try {
            publicar(FALLA_SIEMPRE, "msg-sin-exchange");

            amqp.awaitDeadLetteredAtFirstAttempt(DLQ, "msg-sin-exchange", "retry-unavailable", ESPERA);
            assertThat(ENTREGAS).hasSize(1);
        } finally {
            admin.initialize();
        }
    }

    // ---------- apoyo ----------

    private void publicar(String cuerpo, String messageId) {
        MessageProperties props = new MessageProperties();
        props.setMessageId(messageId);
        props.setType(TIPO);
        props.setHeader("traceparent", "00-traza-de-prueba-01");
        rabbit.send(
                OrderflowTopology.EXCHANGE_EVENTS, TIPO, new Message(cuerpo.getBytes(StandardCharsets.UTF_8), props));
    }

    private static String cuerpoDe(Message message) {
        return new String(message.getBody(), StandardCharsets.UTF_8);
    }

    private List<String> escalones() {
        return retry.tiers().stream()
                .map(ttl -> OrderflowTopology.retryQueueOf(COLA, ttl))
                .toList();
    }

    private int mensajesEn(String cola) {
        QueueInformation info = admin.getQueueInfo(cola);
        assertThat(info).as("la cola %s no existe", cola).isNotNull();
        return info.getMessageCount();
    }

    /** Ni en la cola de trabajo, ni esperando, ni en la DLQ: el mensaje se confirmó y ya no está. */
    private void esperarTodoVacio() {
        Awaitility.await("el mensaje se confirma y desaparece")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> {
                    assertThat(mensajesEn(COLA)).isZero();
                    assertThat(escalones())
                            .allSatisfy(cola ->
                                    assertThat(mensajesEn(cola)).as(cola).isZero());
                });
        assertThat(mensajesEn(DLQ)).isZero();
    }

    private double reintentos(String escalon) {
        Counter contador = meters.find(RetryScheduler.METRIC_RETRY)
                .tag("consumer", CONSUMER)
                .tag("tier", escalon)
                .counter();
        return contador != null ? contador.count() : 0;
    }
}
