package com.orderflow.messaging.dlq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import java.nio.charset.StandardCharsets;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.time.Instant;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.TestConstructor;

import com.fasterxml.jackson.core.JacksonException;
import com.orderflow.events.EventJson;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.messaging.amqp.OriginHeaders;
import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.orderflow.messaging.listener.PermanentProcessingException;
import com.orderflow.messaging.retry.RetryProperties;
import com.orderflow.messaging.retry.RetryScheduler;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.testing.AbstractIntegrationTest;
import com.orderflow.testing.AmqpProbe;
import com.rabbitmq.client.Channel;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * RF-08 contra un broker real: lo que va a la DLQ llega como copia que dice por qué falló, de
 * dónde venía y cuántas veces se reintentó (ADR-012), y si esa copia no se puede dejar, el
 * mensaje llega igual por el DLX nativo de la cola.
 *
 * <p>Los headers largos llegan como {@code LongString} y no como {@code String}: Spring solo
 * convierte los de menos de 1 KB. Por eso aquí se leen con {@code toString()}.
 */
@SpringBootTest(properties = "spring.rabbitmq.listener.simple.prefetch=1")
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class DeadLetterIT extends AbstractIntegrationTest {

    private static final String COLA = "q.test.dlq";
    private static final String DLQ = OrderflowTopology.deadLetterQueueOf(COLA);
    private static final String TIPO = "test.dlq.v1";
    private static final String CONSUMER = "test.dlq";

    /** Su DLX nativo apunta a otra cola, y la que le tocaría por convención no existe. */
    private static final String COLA_SIN_DLQ = "q.test.dlq-respaldo";

    private static final String DLQ_NATIVA = "q.test.dlq-respaldo.nativa";

    private static final String JSON_ROTO = "{roto";
    private static final String FALLA_SIEMPRE = "falla-siempre";
    private static final String MENSAJE_ENORME = "mensaje-enorme";

    private static final Duration ESPERA = Duration.ofSeconds(20);

    @TestConfiguration
    static class ColasDePrueba {

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        /** La misma función que declara las colas reales, sobre una que nadie más consume. */
        @Bean
        Declarables colaDeTrabajoDePrueba(RetryProperties retry) {
            return new Declarables(OrderflowTopology.workQueue(COLA, retry.tiers(), TIPO));
        }

        /**
         * Una cola cuya copia a {@code q.test.dlq-respaldo.dlq} vuelve por mandatory, pero cuyo
         * nack nativo sí tiene adónde ir. Es la forma de provocar con un broker real lo que en
         * producción sería un confirm que no llega.
         */
        @Bean
        Declarables colaSinDlqPorConvencion() {
            return new Declarables(
                    QueueBuilder.durable(COLA_SIN_DLQ)
                            .deadLetterExchange(OrderflowTopology.EXCHANGE_DLX)
                            .deadLetterRoutingKey(DLQ_NATIVA)
                            .build(),
                    QueueBuilder.durable(DLQ_NATIVA).build(),
                    new Binding(
                            DLQ_NATIVA,
                            Binding.DestinationType.QUEUE,
                            OrderflowTopology.EXCHANGE_DLX,
                            DLQ_NATIVA,
                            null));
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

        @RabbitListener(queues = {COLA, COLA_SIN_DLQ})
        public void onMessage(Message message, Channel channel) throws java.io.IOException {
            dispatcher.dispatch(CONSUMER, message, channel, m -> {
                switch (new String(m.getBody(), StandardCharsets.UTF_8)) {
                    case JSON_ROTO -> EventJson.readEnvelope(JSON_ROTO, OrderCreatedV1.class);
                    case FALLA_SIEMPRE ->
                        throw new IllegalStateException(
                                "envoltorio de prueba", new SQLTransientConnectionException("la base no responde"));
                    case MENSAJE_ENORME -> throw new PermanentProcessingException("a" + "ñ".repeat(5_000));
                    default -> {
                        // se procesa bien
                    }
                }
            });
        }
    }

    private final RabbitTemplate rabbit;
    private final AmqpAdmin admin;
    private final RetryProperties retry;
    private final AmqpProbe amqp;

    DeadLetterIT(RabbitTemplate rabbit, AmqpAdmin admin, RetryProperties retry) {
        this.rabbit = rabbit;
        this.admin = admin;
        this.retry = retry;
        this.amqp = new AmqpProbe(rabbit);
    }

    @BeforeEach
    void estadoLimpio() {
        admin.purgeQueue(COLA);
        admin.purgeQueue(DLQ);
        retry.tiers().forEach(ttl -> admin.purgeQueue(OrderflowTopology.retryQueueOf(COLA, ttl)));
        admin.purgeQueue(COLA_SIN_DLQ);
        admin.purgeQueue(DLQ_NATIVA);
    }

    // ---------- tests ----------

    @Test
    void dispatch_conFalloPermanente_dejaEnLaDlqUnaSolaCopiaConElDiagnosticoYElOrigen() throws Exception {
        Instant antes = Instant.now();

        publicar(JSON_ROTO, "msg-roto");

        Message muerto = amqp.awaitDeadLetteredAtFirstAttempt(DLQ, "msg-roto", "permanent", ESPERA);
        MessageProperties props = muerto.getMessageProperties();
        // la causa raíz es la de Jackson; la de fuera, la que envuelve EventJson, abre la traza
        assertThat(JacksonException.class).isAssignableFrom(Class.forName(header(props, "x-exception-class")));
        assertThat(header(props, DeadLetterPublisher.HEADER_EXCEPTION_MESSAGE)).isNotBlank();
        assertThat(header(props, DeadLetterPublisher.HEADER_STACKTRACE))
                .startsWith("java.io.UncheckedIOException: JSON de evento inválido");
        assertThat(props.getHeaders())
                .containsEntry(OriginHeaders.HEADER_EXCHANGE, OrderflowTopology.EXCHANGE_EVENTS)
                .containsEntry(OriginHeaders.HEADER_ROUTING_KEY, TIPO)
                .containsEntry("traceparent", "00-traza-de-prueba-01");
        assertThat(Instant.parse(header(props, DeadLetterPublisher.HEADER_FAILED_AT)))
                .isBetween(antes, Instant.now());
        assertThat(new String(muerto.getBody(), StandardCharsets.UTF_8)).isEqualTo(JSON_ROTO);
        assertThat(props.getType()).isEqualTo(TIPO);
        // sin volver a marcarla, un reinicio del broker vaciaría la DLQ
        assertThat(props.getReceivedDeliveryMode()).isEqualTo(MessageDeliveryMode.PERSISTENT);
        // copia + ack, no copia + nack: con el nack nativo además, llegaría un segundo mensaje
        Awaitility.await("no llega una segunda copia")
                .during(Duration.ofSeconds(1))
                .atMost(Duration.ofSeconds(3))
                .until(() -> mensajesEn(DLQ) == 0);
        assertThat(mensajesEn(COLA)).isZero();
    }

    @Test
    void dispatch_conUnFalloTransitorioQueNoMejora_llegaTrasLosEscalonesConLaCausaRaizYElOrigenReal() {
        Instant antes = Instant.now();

        publicar(FALLA_SIEMPRE, "msg-agotado");

        Message muerto = amqp.awaitMessageContaining(DLQ, FALLA_SIEMPRE, ESPERA);

        MessageProperties props = muerto.getMessageProperties();
        assertThat(props.getHeaders())
                .containsEntry(DeadLetterPublisher.HEADER_REASON, "retries-exhausted")
                .containsEntry(RetryScheduler.HEADER_RETRY_COUNT, retry.tiers().size())
                .containsEntry(DeadLetterPublisher.HEADER_EXCEPTION_CLASS, "java.sql.SQLTransientConnectionException")
                .containsEntry(DeadLetterPublisher.HEADER_EXCEPTION_MESSAGE, "la base no responde")
                // la última vez llegó por orderflow.retry-return con la cola como routing key, y
                // republicar ahí no sería volver al origen
                .containsEntry(OriginHeaders.HEADER_EXCHANGE, OrderflowTopology.EXCHANGE_EVENTS)
                .containsEntry(OriginHeaders.HEADER_ROUTING_KEY, TIPO);
        assertThat(header(props, DeadLetterPublisher.HEADER_STACKTRACE))
                .startsWith("java.lang.IllegalStateException: envoltorio de prueba");
        // Que esperó en los cuatro escalones no lo puede decir x-death: RabbitMQ 4 descarta el que
        // publica un cliente, y cada copia lo pierde. Lo dice el tiempo, que el broker impone con
        // los TTL y el código no puede acortar.
        assertThat(Duration.between(antes, Instant.parse(header(props, DeadLetterPublisher.HEADER_FAILED_AT))))
                .isGreaterThanOrEqualTo(retry.tiers().stream().reduce(Duration.ZERO, Duration::plus));
        // la copia no arrastra restos del historial del broker que ya no cuadran entre sí
        assertThat(props.getHeaders()).doesNotContainKeys("x-death", "x-first-death-queue", "x-last-death-queue");
        // Spring AMQP 3.2 deriva un retry-count del x-death de cada vuelta y lo publica: la copia
        // diría 1 donde x-retry-count dice 4. Al recibir se lee del header, así que aquí se ve
        assertThat(props.getRetryCount()).as("retry-count de Spring").isZero();
    }

    @Test
    void dispatch_conUnMensajeDeErrorEnorme_dejaEnLaDlqMensajeYTrazaCortadosA4KbSinPartirCaracteres() {
        publicar(MENSAJE_ENORME, "msg-enorme");

        Message muerto = amqp.awaitDeadLetteredAtFirstAttempt(DLQ, "msg-enorme", "permanent", ESPERA);

        MessageProperties props = muerto.getMessageProperties();
        String mensaje = header(props, DeadLetterPublisher.HEADER_EXCEPTION_MESSAGE);
        String traza = header(props, DeadLetterPublisher.HEADER_STACKTRACE);
        assertThat(mensaje.getBytes(StandardCharsets.UTF_8)).hasSizeLessThanOrEqualTo(4096);
        assertThat(traza.getBytes(StandardCharsets.UTF_8)).hasSizeLessThanOrEqualTo(4096);
        assertThat(mensaje).startsWith("aññ");
        // la "a" deja el corte a mitad de una "ñ": uno por bytes a ciegas dejaría media al final
        assertThat(mensaje + traza).as("ningún carácter partido").doesNotContain("�");
    }

    @Test
    void dispatch_siLaCopiaNoQuedaEnLaDlq_elOriginalSaleIgualPorElDlxDeSuCola() {
        MessageProperties props = new MessageProperties();
        props.setMessageId("msg-respaldo");
        props.setType(TIPO);
        rabbit.send("", COLA_SIN_DLQ, new Message(JSON_ROTO.getBytes(StandardCharsets.UTF_8), props));

        Message muerto = amqp.awaitMessageContaining(DLQ_NATIVA, JSON_ROTO, ESPERA);

        // lo movió el broker por el nack: sin diagnóstico, pero el mensaje no se perdió
        assertThat(muerto.getMessageProperties().getMessageId()).isEqualTo("msg-respaldo");
        assertThat(muerto.getMessageProperties().getXDeathHeader())
                .extracting(paso -> paso.get("queue"), paso -> paso.get("reason"), paso -> paso.get("count"))
                .containsExactly(tuple(COLA_SIN_DLQ, "rejected", 1L));
        assertThat(muerto.getMessageProperties().getHeaders()).doesNotContainKey(DeadLetterPublisher.HEADER_REASON);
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

    /** Los de más de 1 KB llegan como LongString: toString() da el texto en los dos casos. */
    private static String header(MessageProperties props, String nombre) {
        Object valor = props.getHeaders().get(nombre);
        assertThat(valor).as("header %s", nombre).isNotNull();
        return valor.toString();
    }

    private int mensajesEn(String cola) {
        return admin.getQueueInfo(cola).getMessageCount();
    }
}
