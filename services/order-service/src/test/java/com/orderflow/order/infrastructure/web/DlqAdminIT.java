package com.orderflow.order.infrastructure.web;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestConstructor;

import com.fasterxml.jackson.databind.JsonNode;
import com.orderflow.messaging.amqp.ConfirmedPublisher;
import com.orderflow.messaging.amqp.OriginHeaders;
import com.orderflow.messaging.dlq.DeadLetterPublisher;
import com.orderflow.messaging.dlq.DeadLetterReason;
import com.orderflow.messaging.dlq.DeadLetterReplayer;
import com.orderflow.messaging.retry.RetryProperties;
import com.orderflow.messaging.retry.RetryScheduler;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.testing.AbstractIntegrationTest;

/**
 * RF-10 contra un broker real (ADR-013): el peek lee la DLQ sin consumirla, y el replay devuelve
 * cada mensaje a la cola que falló, y solo a ella, sin el diagnóstico y con los reintentos a cero.
 *
 * <p>Las colas de prueba no tienen consumidor: lo que el replay deja en la cola de trabajo se queda
 * ahí para leerlo. Lo que se deja en la DLQ lo escribe el {@link DeadLetterPublisher} de verdad,
 * para que el peek y el replay vean el formato que se ve en producción.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        // sin publicador: aquí no se crean órdenes, y así no compite por el broker
        properties = "orderflow.outbox.publisher.enabled=false")
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class DlqAdminIT extends AbstractIntegrationTest {

    private static final String COLA = "q.test.dlq-admin";
    private static final String DLQ = OrderflowTopology.deadLetterQueueOf(COLA);
    private static final String TIPO = "test.dlq-admin.v1";

    /** Escucha el mismo type: si el replay pasara por orderflow.events, también le llegaría a ella. */
    private static final String VECINA = "q.test.dlq-admin-vecina";

    /** Una DLQ sin cola de trabajo detrás: la copia del replay vuelve por mandatory. */
    private static final String DLQ_HUERFANA = "q.test.dlq-admin-huerfana.dlq";

    private static final String PEEK = "/api/v1/admin/dlq/{queue}?limit={limit}";
    private static final String REPLAY = "/api/v1/admin/dlq/{queue}/replay?count={count}";

    private static final Duration ESPERA = Duration.ofSeconds(10);

    @DynamicPropertySource
    static void apiDeManagementDelContenedor(DynamicPropertyRegistry registry) {
        registry.add("orderflow.dlq.admin.management-url", RABBITMQ::getHttpUrl);
    }

    @TestConfiguration
    static class ColasDePrueba {

        @Bean
        Declarables colasDeAdministracionDeDlq(RetryProperties retry) {
            List<Declarable> todas = new ArrayList<>(OrderflowTopology.workQueue(COLA, retry.tiers(), TIPO));
            todas.addAll(OrderflowTopology.workQueue(VECINA, retry.tiers(), TIPO));
            todas.add(QueueBuilder.durable(DLQ_HUERFANA).build());
            return new Declarables(todas);
        }
    }

    private final TestRestTemplate http;
    private final RabbitTemplate rabbit;
    private final AmqpAdmin admin;
    private final ConfirmedPublisher confirmado;
    private final DeadLetterPublisher deadLetters;

    DlqAdminIT(TestRestTemplate http, RabbitTemplate rabbit, AmqpAdmin admin) {
        this.http = http;
        this.rabbit = rabbit;
        this.admin = admin;
        this.confirmado = new ConfirmedPublisher(rabbit);
        this.deadLetters = new DeadLetterPublisher(confirmado, Clock.systemUTC());
    }

    @BeforeEach
    void colasVacias() {
        List.of(COLA, DLQ, VECINA, OrderflowTopology.deadLetterQueueOf(VECINA), DLQ_HUERFANA)
                .forEach(admin::purgeQueue);
    }

    // ---------- peek ----------

    @Test
    void peek_conMensajesConYSinDiagnostico_losDevuelveEnOrdenYLosDejaEnLaDlq() {
        dejarEnLaDlqConDiagnostico("peek-1", "{\"n\":1}");
        dejarSinDiagnostico(DLQ, "peek-2", "{\"n\":2}");
        esperarMensajes(DLQ, 2);

        ResponseEntity<JsonNode> respuesta = http.getForEntity(PEEK, JsonNode.class, DLQ, 10);

        assertThat(respuesta.getStatusCode()).as("%s", respuesta.getBody()).isEqualTo(HttpStatus.OK);
        JsonNode mensajes = respuesta.getBody();
        assertThat(idsDe(mensajes)).containsExactly("peek-1", "peek-2");
        JsonNode conDiagnostico = mensajes.get(0);
        assertThat(conDiagnostico.path("type").asText()).isEqualTo(TIPO);
        assertThat(conDiagnostico.path("deathReason").asText()).isEqualTo("permanent");
        assertThat(conDiagnostico.path("payload").asText()).isEqualTo("{\"n\":1}");
        assertThat(conDiagnostico.path("payloadEncoding").asText()).isEqualTo("string");
        JsonNode headers = conDiagnostico.path("headers");
        assertThat(headers.path(DeadLetterPublisher.HEADER_EXCEPTION_CLASS).asText())
                .isEqualTo("java.lang.IllegalArgumentException");
        assertThat(headers.path(DeadLetterPublisher.HEADER_STACKTRACE).asText())
                .startsWith("java.lang.IllegalStateException: envoltorio de prueba");
        assertThat(headers.path(OriginHeaders.HEADER_EXCHANGE).asText()).isEqualTo(OrderflowTopology.EXCHANGE_EVENTS);
        assertThat(headers.path(RetryScheduler.HEADER_RETRY_COUNT).isInt()).isTrue();
        // el respaldo del DLX nativo no trae diagnóstico, y el peek lo enseña igual
        assertThat(mensajes.get(1).get("deathReason").isNull()).isTrue();
        assertThat(mensajes.get(1).path("payload").asText()).isEqualTo("{\"n\":2}");
        // con ack_requeue_false la DLQ estaría vacía; un segundo peek los ve en el mismo orden
        esperarMensajes(DLQ, 2);
        assertThat(idsDe(http.getForEntity(PEEK, JsonNode.class, DLQ, 10).getBody()))
                .containsExactly("peek-1", "peek-2");
    }

    @Test
    void peek_conLimite_devuelveSoloLosPrimeros() {
        dejarEnLaDlqConDiagnostico("limite-1", "{}");
        dejarEnLaDlqConDiagnostico("limite-2", "{}");
        dejarEnLaDlqConDiagnostico("limite-3", "{}");

        ResponseEntity<JsonNode> respuesta = http.getForEntity(PEEK, JsonNode.class, DLQ, 2);

        assertThat(idsDe(respuesta.getBody())).containsExactly("limite-1", "limite-2");
        esperarMensajes(DLQ, 3);
    }

    // ---------- replay ----------

    @Test
    void replay_conCountMenorQueLaDlq_devuelveEsosASuColaSinDiagnosticoYDejaElResto() {
        Instant antes = Instant.now();
        dejarEnLaDlqConDiagnostico("replay-1", "{\"n\":1}");
        dejarSinDiagnostico(DLQ, "replay-2", "{\"n\":2}");
        dejarEnLaDlqConDiagnostico("replay-3", "{\"n\":3}");
        esperarMensajes(DLQ, 3);

        ResponseEntity<JsonNode> respuesta = http.postForEntity(REPLAY, null, JsonNode.class, DLQ, 2);

        assertThat(respuesta.getStatusCode()).as("%s", respuesta.getBody()).isEqualTo(HttpStatus.OK);
        assertThat(respuesta.getBody().path("target").asText()).isEqualTo(COLA);
        assertThat(respuesta.getBody().path("interrupted").asBoolean(true)).isFalse();
        assertThat(textos(respuesta.getBody().path("replayed"))).containsExactly("replay-1", "replay-2");

        Message primero = recibir(COLA);
        MessageProperties props = primero.getMessageProperties();
        assertThat(props.getMessageId()).isEqualTo("replay-1");
        assertThat(new String(primero.getBody(), StandardCharsets.UTF_8)).isEqualTo("{\"n\":1}");
        assertThat(props.getType()).isEqualTo(TIPO);
        assertThat(props.getHeaders())
                .containsEntry(RetryScheduler.HEADER_RETRY_COUNT, 0)
                .containsEntry("traceparent", "00-traza-replay-1-01")
                .containsEntry(OriginHeaders.HEADER_EXCHANGE, OrderflowTopology.EXCHANGE_EVENTS)
                .containsEntry(OriginHeaders.HEADER_ROUTING_KEY, TIPO)
                .doesNotContainKeys(DeadLetterPublisher.DIAGNOSTIC_HEADERS.toArray(String[]::new));
        assertThat(Instant.parse(props.getHeaders()
                        .get(DeadLetterReplayer.HEADER_REPLAYED_AT)
                        .toString()))
                .isBetween(antes, Instant.now());
        assertThat(props.getReceivedDeliveryMode()).isEqualTo(MessageDeliveryMode.PERSISTENT);
        // llegó por la vuelta de los escalones, no por el exchange de negocio
        assertThat(props.getReceivedExchange()).isEqualTo(OrderflowTopology.EXCHANGE_RETRY_RETURN);
        // el del respaldo nativo, sin x-original-*, llega igual
        assertThat(recibir(COLA).getMessageProperties().getMessageId()).isEqualTo("replay-2");

        // por orderflow.events le habría llegado también a la vecina, que no falló
        Awaitility.await("la vecina no recibe el replay")
                .during(Duration.ofSeconds(1))
                .atMost(Duration.ofSeconds(3))
                .until(() -> mensajesEn(VECINA) == 0);
        // Sin el basicAck, replay-1 y replay-2 seguirían en la DLQ, retenidos por un canal de la
        // caché de Spring: el recuento de mensajes listos no lo ve, el de sin ack sí
        Awaitility.await("ningún mensaje sin ack en la DLQ").atMost(ESPERA).until(() -> sinAckEn(DLQ) == 0);
        Message queda = recibir(DLQ);
        assertThat(queda.getMessageProperties().getMessageId()).isEqualTo("replay-3");
    }

    @Test
    void replay_siLaCopiaNoTieneColaDeTrabajo_dejaElMensajeEnLaDlqYResponde503() {
        dejarSinDiagnostico(DLQ_HUERFANA, "huerfano", "{}");
        esperarMensajes(DLQ_HUERFANA, 1);

        ResponseEntity<JsonNode> respuesta = http.postForEntity(REPLAY, null, JsonNode.class, DLQ_HUERFANA, 5);

        assertThat(respuesta.getStatusCode()).as("%s", respuesta.getBody()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(respuesta.getBody().path("target").asText()).isEqualTo("q.test.dlq-admin-huerfana");
        assertThat(respuesta.getBody().get("replayed")).isNotNull().isEmpty();
        // nack con requeue: vuelve entero a la DLQ en lugar de perderse
        assertThat(recibir(DLQ_HUERFANA).getMessageProperties().getMessageId()).isEqualTo("huerfano");
    }

    @Test
    void replay_conLaDlqVacia_respondeSinRepublicarNada() {
        ResponseEntity<JsonNode> respuesta = http.postForEntity(REPLAY, null, JsonNode.class, DLQ, 5);

        assertThat(respuesta.getStatusCode()).as("%s", respuesta.getBody()).isEqualTo(HttpStatus.OK);
        assertThat(respuesta.getBody().get("replayed")).isNotNull().isEmpty();
        assertThat(respuesta.getBody().path("interrupted").asBoolean(true)).isFalse();
    }

    // ---------- entradas inválidas ----------

    @Test
    void peekYReplay_conUnaColaQueNoEsDlq_respondenBadRequestSinTocarla() {
        dejarSinDiagnostico(COLA, "trabajo", "{}");
        esperarMensajes(COLA, 1);

        assertThat(http.getForEntity(PEEK, JsonNode.class, COLA, 10).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(http.postForEntity(REPLAY, null, JsonNode.class, COLA, 1).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);

        // un peek por la API de management lo habría entregado y devuelto, marcado como reentregado
        Message intacto = recibir(COLA);
        assertThat(intacto.getMessageProperties().getMessageId()).isEqualTo("trabajo");
        assertThat(intacto.getMessageProperties().getRedelivered()).isFalse();
    }

    @Test
    void peekYReplay_conLimitesFueraDeRango_respondenBadRequest() {
        assertThat(http.getForEntity(PEEK, JsonNode.class, DLQ, 0).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(http.getForEntity(PEEK, JsonNode.class, DLQ, 101).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(http.postForEntity(REPLAY, null, JsonNode.class, DLQ, 0).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(http.postForEntity(REPLAY, null, JsonNode.class, DLQ, 101).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void peekYReplay_conUnaDlqQueNoExiste_respondenNotFound() {
        assertThat(http.getForEntity(PEEK, JsonNode.class, "q.no-existe.dlq", 10)
                        .getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(http.postForEntity(REPLAY, null, JsonNode.class, "q.no-existe.dlq", 1)
                        .getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
    }

    // ---------- apoyo ----------

    /** La copia que deja el dispatcher cuando el consumidor de COLA falla de forma permanente. */
    private void dejarEnLaDlqConDiagnostico(String messageId, String cuerpo) {
        MessageProperties props = new MessageProperties();
        props.setMessageId(messageId);
        props.setType(TIPO);
        props.setHeader("traceparent", "00-traza-" + messageId + "-01");
        props.setConsumerQueue(COLA);
        props.setReceivedExchange(OrderflowTopology.EXCHANGE_EVENTS);
        props.setReceivedRoutingKey(TIPO);
        RuntimeException fallo =
                new IllegalStateException("envoltorio de prueba", new IllegalArgumentException("causa raíz de prueba"));

        boolean aSalvo = deadLetters.publish(
                new Message(cuerpo.getBytes(StandardCharsets.UTF_8), props), DeadLetterReason.PERMANENT, fallo);

        assertThat(aSalvo).as("copia de %s en la DLQ", messageId).isTrue();
    }

    /**
     * Como lo deja el DLX nativo cuando la copia no se pudo publicar: sin diagnóstico ni origen. Con
     * confirm, igual que las copias con diagnóstico: entre canales distintos no hay orden garantizado,
     * y sin esperar al broker el mensaje siguiente podría adelantarse a este en la cola.
     */
    private void dejarSinDiagnostico(String cola, String messageId, String cuerpo) {
        MessageProperties props = new MessageProperties();
        props.setMessageId(messageId);
        props.setType(TIPO);

        boolean enCola = confirmado.publish("", cola, new Message(cuerpo.getBytes(StandardCharsets.UTF_8), props));

        assertThat(enCola).as("%s en %s", messageId, cola).isTrue();
    }

    /** Lo que el broker ha entregado y nadie ha confirmado. Por AMQP no hay forma de verlo. */
    private static int sinAckEn(String cola) throws Exception {
        String salida = RABBITMQ.execInContainer(
                        "rabbitmqctl", "list_queues", "--silent", "name", "messages_unacknowledged")
                .getStdout();
        return salida.lines()
                .map(linea -> linea.trim().split("\\s+"))
                .filter(columnas -> columnas.length == 2 && columnas[0].equals(cola))
                .mapToInt(columnas -> Integer.parseInt(columnas[1]))
                .findFirst()
                .orElseThrow(() -> new AssertionError("rabbitmqctl no lista %s:%n%s".formatted(cola, salida)));
    }

    private void esperarMensajes(String cola, int cuantos) {
        Awaitility.await("%d mensajes en %s".formatted(cuantos, cola))
                .atMost(ESPERA)
                .until(() -> mensajesEn(cola) == cuantos);
    }

    private int mensajesEn(String cola) {
        return admin.getQueueInfo(cola).getMessageCount();
    }

    private Message recibir(String cola) {
        Message mensaje = rabbit.receive(cola, ESPERA.toMillis());
        assertThat(mensaje).as("un mensaje en %s", cola).isNotNull();
        return mensaje;
    }

    private static List<String> idsDe(JsonNode mensajes) {
        List<String> ids = new ArrayList<>();
        mensajes.forEach(mensaje -> ids.add(mensaje.path("messageId").asText()));
        return ids;
    }

    private static List<String> textos(JsonNode lista) {
        List<String> valores = new ArrayList<>();
        lista.forEach(valor -> valores.add(valor.asText()));
        return valores;
    }
}
