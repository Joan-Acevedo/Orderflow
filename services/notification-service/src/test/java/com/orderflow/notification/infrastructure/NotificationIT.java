package com.orderflow.notification.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mail.javamail.JavaMailSenderImpl;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestConstructor;

import com.fasterxml.jackson.databind.JsonNode;
import com.orderflow.events.EventData;
import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.OrderCancelledV1;
import com.orderflow.events.OrderConfirmedV1;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.events.OrderTimedOutV1;
import com.orderflow.events.Ulid;
import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.testing.AbstractIntegrationTest;
import com.orderflow.testing.AmqpProbe;
import com.orderflow.testing.MailpitProbe;
import com.orderflow.testing.SharedMailpit;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * RF-13 (ADR-022): llega un evento de la orden por la cola real y sale un email de verdad, contra un
 * SMTP de verdad (Mailpit). Lo que se prueba sobre todo es lo que hace honesta la promesa
 * <i>at-least-once</i>: que las dos capas de deduplicación impiden el email repetido en los casos que
 * se pueden impedir, y que un fallo de envío no se lleva el aviso por delante.
 *
 * <p>Cada test usa una orden nueva y busca sus emails por el asunto: el buzón es de toda la suite.
 */
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class NotificationIT extends AbstractIntegrationTest {

    private static final String CONSUMER = "notification.order";
    private static final String COLA = OrderflowTopology.QUEUE_NOTIFICATION_ORDER;
    private static final String DLQ = OrderflowTopology.deadLetterQueueOf(COLA);
    private static final Duration ESPERA = Duration.ofSeconds(20);

    private final RabbitTemplate rabbit;
    private final JdbcTemplate jdbc;
    private final MeterRegistry meters;
    private final JavaMailSenderImpl mailSender;
    private final MailpitProbe mailpit = SharedMailpit.probe();
    private final AmqpProbe amqp;

    NotificationIT(RabbitTemplate rabbit, JdbcTemplate jdbc, MeterRegistry meters, JavaMailSenderImpl mailSender) {
        this.rabbit = rabbit;
        this.jdbc = jdbc;
        this.meters = meters;
        this.mailSender = mailSender;
        this.amqp = new AmqpProbe(rabbit);
    }

    @DynamicPropertySource
    static void smtp(DynamicPropertyRegistry registry) {
        registry.add("spring.mail.host", SharedMailpit::smtpHost);
        registry.add("spring.mail.port", SharedMailpit::smtpPort);
    }

    /** El modo chaos es del contenedor, no del test: si un test falla a medias, el siguiente no lo hereda. */
    @AfterEach
    void smtpSano() {
        mailpit.acceptAll();
    }

    @Test
    void orderCreated_unaVez_enviaUnEmailDeOrdenRecibidaConLineasYTotal() {
        UUID orderId = UUID.randomUUID();
        EventEnvelope<OrderCreatedV1> creada = creada(orderId);

        publicar(creada);

        JsonNode email = esperarEmails(orderId, 1).get(0);
        assertThat(email.path("Subject").asText()).isEqualTo("Order " + orderId + " received");
        assertThat(email.path("To").get(0).path("Address").asText()).isEqualTo("customers@orderflow.test");
        assertThat(mailpit.textOf(email.path("ID").asText())).contains("2 x SKU-1", "Total: 43.00 EUR");
        assertThat(jdbc.queryForMap(
                        "SELECT notification_type, source_message_id FROM sent_notification WHERE order_id = ?",
                        orderId))
                .containsEntry("notification_type", "ORDER_RECEIVED")
                .containsEntry("source_message_id", creada.id());
    }

    @Test
    void orderConfirmedYOrderCancelled_enviaUnEmailPorHito() {
        UUID orderId = UUID.randomUUID();

        publicar(creada(orderId));
        publicar(evento(orderId, new OrderConfirmedV1(orderId, Instant.now())));
        publicar(evento(orderId, new OrderCancelledV1(orderId, "CARD_DECLINED", Instant.now())));

        List<JsonNode> emails = esperarEmails(orderId, 3);
        assertThat(emails)
                .extracting(email -> email.path("Subject").asText())
                .containsExactlyInAnyOrder(
                        "Order " + orderId + " received",
                        "Order " + orderId + " confirmed",
                        "Order " + orderId + " cancelled");
        JsonNode cancelacion = emails.stream()
                .filter(email -> email.path("Subject").asText().endsWith("cancelled"))
                .findFirst()
                .orElseThrow();
        assertThat(mailpit.textOf(cancelacion.path("ID").asText())).contains("Reason: CARD_DECLINED");
    }

    @Test
    void orderTimedOut_yUnTipoDesconocido_seConfirmanSinEmailNiMarca() {
        UUID orderId = UUID.randomUUID();
        int dlqAntes = profundidad(DLQ);
        EventEnvelope<OrderTimedOutV1> vencida = evento(orderId, new OrderTimedOutV1(orderId, Instant.now()));
        // Un evento de la familia que este servicio no conoce: la cola usa comodín (order.#)
        String desconocidoId = Ulid.generate();

        publicar(vencida);
        publicarCrudo("order.shipped.v1", desconocidoId, "order.shipped.v1", "{}");
        // El de control demuestra que el consumidor sigue vivo y que el buzón se está mirando bien
        publicar(creada(orderId));

        esperarEmails(orderId, 1);
        // "No llega nada más" solo se puede afirmar durante un tiempo: el de toda la escalera de retry
        // del perfil it (1 s) y un margen. Si los ignorados fueran a reintentarse, acabarían en la DLQ
        Awaitility.await("ni emails de más ni mensajes en la DLQ")
                .during(Duration.ofSeconds(2))
                .atMost(Duration.ofSeconds(5))
                .until(() -> mailpit.messagesAbout(orderId).size() == 1 && profundidad(DLQ) == dlqAntes);
        assertThat(marcados(vencida.id(), desconocidoId))
                .as("lo que no se avisa no pasa por el IdempotentHandler")
                .isZero();
    }

    @Test
    void mismoMessageId20Veces_enviaUnSoloEmail() throws Exception {
        UUID orderId = UUID.randomUUID();
        EventEnvelope<OrderCreatedV1> creada = creada(orderId);
        double antes = procesados();

        publicarEnParalelo(Collections.nCopies(20, creada));

        Awaitility.await("las 20 entregas procesadas").atMost(ESPERA).until(() -> procesados() - antes >= 20);
        assertThat(mailpit.messagesAbout(orderId)).hasSize(1);
        assertThat(enviadas(orderId)).isEqualTo(1);
    }

    @Test
    void mismoHechoConOtroMessageId_enParalelo_enviaUnSoloEmail() throws Exception {
        // Dos hechos iguales con ids distintos: processed_message no los distingue, la clave de
        // negocio sí. Es la segunda capa (ADR-022), la que también cubre un replay tras la purga
        UUID orderId = UUID.randomUUID();
        Instant confirmada = Instant.now();
        EventEnvelope<OrderConfirmedV1> uno = evento(orderId, new OrderConfirmedV1(orderId, confirmada));
        EventEnvelope<OrderConfirmedV1> otro = evento(orderId, new OrderConfirmedV1(orderId, confirmada));
        double antes = procesados();

        publicarEnParalelo(List.of(uno, otro));

        Awaitility.await("las dos entregas procesadas").atMost(ESPERA).until(() -> procesados() - antes >= 2);
        assertThat(mailpit.messagesAbout(orderId)).hasSize(1);
        assertThat(enviadas(orderId)).isEqualTo(1);
        assertThat(marcados(uno.id(), otro.id()))
                .as("los dos mensajes se procesaron: uno envió y el otro encontró la fila")
                .isEqualTo(2);
    }

    @Test
    void jsonRotoOSinTipo_vaALaDlqAlPrimerIntento() {
        String roto = Ulid.generate();
        String sinTipo = Ulid.generate();

        // De uno en uno: la espera descarta lo que no busca, y si el segundo llegara antes a la DLQ, la
        // primera espera se lo llevaría por delante
        publicarCrudo(OrderCreatedV1.TYPE, roto, OrderCreatedV1.TYPE, "{\"specversion\":\"1.0\",\"id\":");
        amqp.awaitDeadLetteredAtFirstAttempt(DLQ, roto, "permanent", ESPERA);

        publicarCrudo(OrderCreatedV1.TYPE, sinTipo, null, EventJson.toJson(creada(UUID.randomUUID())));
        amqp.awaitDeadLetteredAtFirstAttempt(DLQ, sinTipo, "permanent", ESPERA);
    }

    @Test
    void smtpRechazaCon451_reintentaYEnviaCuandoVuelve() {
        // Un 4xx es "ahora no": el aviso espera en un escalón de retry y sale cuando el servidor acepta
        UUID orderId = UUID.randomUUID();
        int dlqAntes = profundidad(DLQ);
        // Mailpit no cuenta en SMTPRejected lo que rechaza su modo chaos: el intento fallido se ve aquí
        double fallosAntes = fallosTransitorios();
        mailpit.rejectRecipients(451);

        publicar(creada(orderId));

        // Poll corto: la escalera del perfil it entera dura 1 s, y el servidor tiene que volver antes
        Awaitility.await("el SMTP rechaza el primer intento")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(20))
                .until(() -> fallosTransitorios() > fallosAntes);
        mailpit.acceptAll();

        esperarEmails(orderId, 1);
        assertThat(enviadas(orderId)).isEqualTo(1);
        assertThat(profundidad(DLQ)).as("un 4xx no manda el aviso a la DLQ").isEqualTo(dlqAntes);
    }

    @Test
    void smtpRechazaCon550_vaALaDlqAlPrimerIntentoSinDejarRastro() {
        // Un 5xx no cambia esperando: a la DLQ al primer intento, y sin fila ni marca para que el
        // replay (ADR-013) lo envíe cuando se corrija la causa
        UUID orderId = UUID.randomUUID();
        EventEnvelope<OrderCreatedV1> creada = creada(orderId);
        mailpit.rejectRecipients(550);

        publicar(creada);

        amqp.awaitDeadLetteredAtFirstAttempt(DLQ, creada.id(), "permanent", ESPERA);
        assertThat(mailpit.messagesAbout(orderId)).isEmpty();
        assertThat(enviadas(orderId)).isZero();
        assertThat(marcados(creada.id())).isZero();
    }

    @Test
    void javaMailSender_tieneTimeoutsDeCincoSegundos() {
        // El envío ocurre con la transacción abierta: un SMTP colgado no puede retener el hilo y la
        // conexión del pool más de lo que marcan estos tres (ADR-022)
        assertThat(mailSender.getJavaMailProperties())
                .containsEntry("mail.smtp.connectiontimeout", "5000")
                .containsEntry("mail.smtp.timeout", "5000")
                .containsEntry("mail.smtp.writetimeout", "5000");
    }

    // ---------- eventos ----------

    private static EventEnvelope<OrderCreatedV1> creada(UUID orderId) {
        return evento(
                orderId,
                new OrderCreatedV1(
                        orderId,
                        UUID.randomUUID(),
                        List.of(new OrderCreatedV1.Line("SKU-1", 2, new BigDecimal("21.50"))),
                        new BigDecimal("43.00"),
                        "EUR"));
    }

    private static <T extends EventData> EventEnvelope<T> evento(UUID orderId, T data) {
        return EventEnvelope.of("/orderflow/order-service", "order/" + orderId, data, null, null, null);
    }

    // ---------- publicación ----------

    private void publicar(EventEnvelope<?> sobre) {
        publicarCrudo(sobre.type(), sobre.id(), sobre.type(), EventJson.toJson(sobre));
    }

    private void publicarCrudo(String routingKey, String messageId, String type, String cuerpo) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setMessageId(messageId);
        props.setType(type);
        rabbit.send(
                OrderflowTopology.EXCHANGE_EVENTS,
                routingKey,
                new Message(cuerpo.getBytes(StandardCharsets.UTF_8), props));
    }

    /** Suelta las publicaciones a la vez: el consumidor tiene concurrencia real (2–8 hilos). */
    private void publicarEnParalelo(List<? extends EventEnvelope<?>> sobres) throws Exception {
        CountDownLatch salida = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(sobres.size())) {
            List<Future<?>> lanzadas = new ArrayList<>();
            for (EventEnvelope<?> sobre : sobres) {
                lanzadas.add(pool.submit(() -> {
                    salida.await();
                    publicar(sobre);
                    return null;
                }));
            }
            salida.countDown();
            for (Future<?> lanzada : lanzadas) {
                lanzada.get();
            }
        }
    }

    // ---------- consultas ----------

    private List<JsonNode> esperarEmails(UUID orderId, int cuantos) {
        Awaitility.await("%d email(s) de la orden %s".formatted(cuantos, orderId))
                .atMost(ESPERA)
                .until(() -> mailpit.messagesAbout(orderId).size() >= cuantos);
        List<JsonNode> emails = mailpit.messagesAbout(orderId);
        assertThat(emails).hasSize(cuantos);
        return emails;
    }

    /**
     * Entregas que el {@code IdempotentHandler} cerró, con efecto o como duplicado. En este módulo solo
     * hay un contexto consumiendo, así que el contador cuenta todo lo que llega a la cola.
     */
    private double procesados() {
        return meters.find(IdempotentHandler.METRIC_PROCESSED).tag("consumer", CONSUMER).counters().stream()
                .mapToDouble(Counter::count)
                .sum();
    }

    private double fallosTransitorios() {
        return meters
                .find(ManualAckDispatcher.METRIC_FAILURES)
                .tag("consumer", CONSUMER)
                .tag("kind", "transient")
                .counters()
                .stream()
                .mapToDouble(Counter::count)
                .sum();
    }

    private int enviadas(UUID orderId) {
        return jdbc.queryForObject("SELECT count(*) FROM sent_notification WHERE order_id = ?", Integer.class, orderId);
    }

    private int marcados(String... messageIds) {
        return jdbc.queryForObject(
                "SELECT count(*) FROM processed_message WHERE consumer_name = ? AND message_id = ANY (?)",
                Integer.class,
                CONSUMER,
                messageIds);
    }

    private int profundidad(String cola) {
        return new RabbitAdmin(rabbit.getConnectionFactory()).getQueueInfo(cola).getMessageCount();
    }
}
