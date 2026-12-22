package com.orderflow.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.support.StaticApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestConstructor;
import org.springframework.transaction.support.TransactionTemplate;

import com.orderflow.events.EventEnvelope;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.messaging.tracing.CorrelationIdObservationFilter;
import com.orderflow.testing.AbstractIntegrationTest;

import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.handler.DefaultTracingObservationHandler;
import io.micrometer.tracing.handler.PropagatingSenderTracingObservationHandler;
import io.micrometer.tracing.otel.bridge.OtelCurrentTraceContext;
import io.micrometer.tracing.otel.bridge.OtelPropagator;
import io.micrometer.tracing.otel.bridge.OtelTracer;
import io.micrometer.tracing.propagation.Propagator;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.SpanId;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;

/**
 * La traza sigue a través del outbox (tarea 4.2, RNF-07, ADR-020). Quien escribe la fila deja en
 * {@code headers} el contexto de su span. El publicador lo restaura como padre de un span propio, y
 * el envío de Spring AMQP cuelga de ese span.
 *
 * <p>Con un tracer de OpenTelemetry de verdad y la instrumentación real de Spring AMQP, sin dobles:
 * lo que se prueba es que las tres piezas encajan. Un {@code traceparent} copiado sin más al mensaje
 * no lo pasaría, porque el envío no tendría como padre el span del outbox. La cadena entre servicios
 * la comprueba {@code TracePropagationIT}, en el e2e.
 */
@SpringBootTest(
        properties = {
            "spring.sql.init.mode=always",
            "spring.rabbitmq.publisher-confirm-type=simple",
            "orderflow.outbox.publisher.enabled=false" // los tests drenan a mano, sin loop
        })
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class OutboxTracePropagationIT extends AbstractIntegrationTest {

    private static final String EXCHANGE = "orderflow.events";
    private static final String QUEUE = "q.test.outbox-traza";
    private static final String SPAN_DEL_OUTBOX = "outbox publish " + OrderCreatedV1.TYPE;

    private static final AttributeKey<String> CORRELACION =
            AttributeKey.stringKey(CorrelationIdObservationFilter.TAG_CORRELATION);
    private static final AttributeKey<String> FILA = AttributeKey.stringKey(OutboxTracing.TAG_ID);
    private static final AttributeKey<String> TIPO = AttributeKey.stringKey(OutboxTracing.TAG_EVENT_TYPE);
    private static final AttributeKey<Long> INTENTO = AttributeKey.longKey(OutboxTracing.TAG_ATTEMPT);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final RabbitTemplate rabbit;

    private final SpansEnMemoria spans = new SpansEnMemoria();
    private SdkTracerProvider proveedor;
    private Tracer tracer;
    private OutboxTracing tracing;
    /** Instrumentado como en los servicios con {@code template.observation-enabled: true} */
    private RabbitTemplate rabbitConTraza;

    OutboxTracePropagationIT(JdbcTemplate jdbc, TransactionTemplate tx, RabbitTemplate rabbit) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.rabbit = rabbit;
    }

    @BeforeEach
    void preparar() {
        RabbitAdmin admin = new RabbitAdmin(rabbit.getConnectionFactory());
        TopicExchange exchange = new TopicExchange(EXCHANGE, true, false);
        org.springframework.amqp.core.Queue cola = new org.springframework.amqp.core.Queue(QUEUE, true);
        admin.declareExchange(exchange);
        admin.declareQueue(cola);
        admin.declareBinding(BindingBuilder.bind(cola).to(exchange).with(OrderCreatedV1.TYPE));
        admin.purgeQueue(QUEUE);
        jdbc.update("DELETE FROM outbox_event");

        // Lo que monta Boot con el puente de OpenTelemetry, pero exportando a memoria. El exportador
        // simple entrega cada span al terminar: no hay lotes que esperar.
        proveedor = SdkTracerProvider.builder()
                .addSpanProcessor(SimpleSpanProcessor.create(spans))
                .build();
        io.opentelemetry.api.trace.Tracer otel = proveedor.get("outbox-trace-it");
        tracer = new OtelTracer(otel, new OtelCurrentTraceContext(), evento -> {});
        Propagator propagator =
                new OtelPropagator(ContextPropagators.create(W3CTraceContextPropagator.getInstance()), otel);
        tracing = new OutboxTracing(tracer, propagator);

        ObservationRegistry registro = ObservationRegistry.create();
        registro.observationConfig()
                .observationHandler(new ObservationHandler.FirstMatchingCompositeObservationHandler(
                        new PropagatingSenderTracingObservationHandler<>(tracer, propagator),
                        new DefaultTracingObservationHandler(tracer)));
        // El template saca el registro de su contexto en el primer envío observado
        StaticApplicationContext contexto = new StaticApplicationContext();
        contexto.getBeanFactory().registerSingleton("observationRegistry", registro);
        contexto.refresh();
        rabbitConTraza = new RabbitTemplate(rabbit.getConnectionFactory());
        rabbitConTraza.setObservationEnabled(true);
        rabbitConTraza.setApplicationContext(contexto);
    }

    @AfterEach
    void cerrarTracer() {
        proveedor.close();
    }

    @Test
    void append_dentroDeUnSpan_guardaElContextoDeEseSpanYNoElCampoDelSobre() {
        // el sobre trae su propio traceparent: tiene que ganar el del span activo
        Span post = escritaDentroDelPost(unEvento());

        assertThat(traceparentGuardado())
                .isEqualTo("00-%s-%s-01"
                        .formatted(post.context().traceId(), post.context().spanId()));
    }

    @Test
    void publishPendingBatch_filaEscritaDentroDeUnSpan_elEnvioCuelgaDeUnSpanDelOutboxHijoDeQuienLaEscribio() {
        EventEnvelope<OrderCreatedV1> evento = unEvento();
        escritaDentroDelPost(evento);
        UUID fila = jdbc.queryForObject("SELECT id FROM outbox_event", UUID.class);

        assertThat(publicador(EXCHANGE).publishPendingBatch()).isEqualTo(1);

        SpanData escritor = spans.unicoLlamado("POST /orders");
        SpanData outbox = spans.unicoLlamado(SPAN_DEL_OUTBOX);
        SpanData envio = spans.unicoDeTipo(SpanKind.PRODUCER);
        assertThat(List.of(outbox.getTraceId(), envio.getTraceId()))
                .as("todo en la traza de quien escribió la fila")
                .containsOnly(escritor.getTraceId());
        assertThat(outbox.getParentSpanId())
                .as("el span del outbox cuelga de quien escribió la fila")
                .isEqualTo(escritor.getSpanId());
        assertThat(envio.getParentSpanId())
                .as("el envío de Spring AMQP cuelga del span del outbox")
                .isEqualTo(outbox.getSpanId());
        assertThat(conError(outbox)).isFalse();
        assertThat(outbox.getAttributes().get(CORRELACION)).isEqualTo(evento.correlationId());
        assertThat(outbox.getAttributes().get(FILA)).isEqualTo(fila.toString());
        assertThat(outbox.getAttributes().get(TIPO)).isEqualTo(OrderCreatedV1.TYPE);
        assertThat(outbox.getAttributes().get(INTENTO)).isEqualTo(1L);

        // El consumidor hereda el contexto del envío, no el guardado en la fila
        Message recibido = rabbit.receive(QUEUE, 5_000);
        assertThat(recibido).isNotNull();
        assertThat(recibido.getMessageProperties().getHeader("traceparent").toString())
                .isEqualTo("00-%s-%s-01".formatted(envio.getTraceId(), envio.getSpanId()));
    }

    @Test
    void publishPendingBatch_filaEscritaSinSpan_publicaEnUnSpanRaiz() {
        appendEnTx(unEvento());
        assertThat(traceparentGuardado())
                .as("sin span activo no hay contexto que guardar")
                .isNull();

        assertThat(publicarDentroDeOtroSpan()).isEqualTo(1);

        assertThat(spans.unicoLlamado(SPAN_DEL_OUTBOX).getParentSpanId())
                .as("raíz, aunque el hilo que publica tenga otro span activo")
                .isEqualTo(SpanId.getInvalid());
        assertThat(rabbit.receive(QUEUE, 5_000)).isNotNull();
    }

    @Test
    void publishPendingBatch_traceparentIlegible_publicaIgualEnUnSpanRaiz() {
        appendEnTx(unEvento());
        jdbc.update("UPDATE outbox_event SET headers = headers || '{\"traceparent\": \"no-es-un-traceparent\"}'");

        assertThat(publicarDentroDeOtroSpan())
                .as("la traza nunca impide publicar")
                .isEqualTo(1);

        // Extraer parte del contexto activo del hilo: un traceparent ilegible lo heredaría
        assertThat(spans.unicoLlamado(SPAN_DEL_OUTBOX).getParentSpanId())
                .as("raíz, aunque el hilo que publica tenga otro span activo")
                .isEqualTo(SpanId.getInvalid());
        assertThat(rabbit.receive(QUEUE, 5_000)).isNotNull();
    }

    @Test
    void publishPendingBatch_filaConHeadersNulos_noDeshaceLasFilasAnterioresDelLote() {
        escritaDentroDelPost(unEvento());
        UUID buena = jdbc.queryForObject("SELECT id FROM outbox_event", UUID.class);
        // la siguiente, corrupta: un escritor con un bug o un UPDATE a mano. Cumple el NOT NULL
        escritaDentroDelPost(unEvento());
        jdbc.update("UPDATE outbox_event SET headers = 'null' WHERE id <> ?", buena);

        assertThat(publicador(EXCHANGE).publishPendingBatch())
                .as("la traza nunca impide publicar")
                .isEqualTo(1);

        assertThat(jdbc.queryForObject(
                        "SELECT published_at IS NOT NULL FROM outbox_event WHERE id = ?", Boolean.class, buena))
                .as("la fila buena sigue publicada: el lote comitea")
                .isTrue();
        // La corrupta falla como cualquier otra, con backoff, y no se reintenta en cada tick
        assertThat(jdbc.queryForObject("SELECT attempts FROM outbox_event WHERE id <> ?", Integer.class, buena))
                .isEqualTo(1);
    }

    @Test
    void publishPendingBatch_conUnTemplateSinInstrumentar_noCopiaAlMensajeElContextoGuardado() {
        escritaDentroDelPost(unEvento());
        assertThat(traceparentGuardado()).isNotNull();

        // el template de Boot en este contexto no tiene observation-enabled: no escribe traceparent
        assertThat(publicador(EXCHANGE, rabbit).publishPendingBatch()).isEqualTo(1);

        // El contexto guardado es el padre del span del outbox, no un header que se copie
        Message recibido = rabbit.receive(QUEUE, 5_000);
        assertThat(recibido).isNotNull();
        assertThat(recibido.getMessageProperties().getHeaders()).doesNotContainKey("traceparent");
    }

    @Test
    void publishPendingBatch_sinConfirm_marcaElSpanConErrorYElReintentoCuelgaDelMismoPadre() {
        Span post = escritaDentroDelPost(unEvento());

        assertThat(publicador("no.existe").publishPendingBatch()).isZero();
        // vence el backoff sin esperarlo: lo que se prueba es la traza del reintento, no el reloj
        jdbc.update("UPDATE outbox_event SET next_attempt_at = now()");
        assertThat(publicador(EXCHANGE).publishPendingBatch()).isEqualTo(1);

        assertThat(spans.llamados(SPAN_DEL_OUTBOX))
                .extracting(
                        span -> span.getAttributes().get(INTENTO),
                        OutboxTracePropagationIT::conError,
                        SpanData::getParentSpanId)
                .containsExactly(
                        tuple(1L, true, post.context().spanId()),
                        tuple(2L, false, post.context().spanId()));
    }

    /**
     * Si Jaeger lo pinta en rojo. Sin error, el puente deja el estado en UNSET o en OK según cómo se
     * abrió el span, y eso no es lo que se prueba.
     */
    private static boolean conError(SpanData span) {
        return span.getStatus().getStatusCode() == StatusCode.ERROR;
    }

    // ---------- apoyo ----------

    private OutboxPublisher publicador(String exchange) {
        return publicador(exchange, rabbitConTraza);
    }

    private OutboxPublisher publicador(String exchange, RabbitTemplate template) {
        return new OutboxPublisher(
                jdbc,
                tx,
                template,
                new OutboxProperties(null, exchange, 100, Duration.ofSeconds(5), Duration.ofMinutes(5)),
                tracing);
    }

    /** Publica con otro span activo en el hilo, que el span del outbox no debe heredar. */
    @SuppressWarnings("try") // el scope no se lee: abrirlo y cerrarlo es lo que activa el span
    private int publicarDentroDeOtroSpan() {
        Span ajeno = tracer.nextSpan().name("ajeno").start();
        try (Tracer.SpanInScope activo = tracer.withSpan(ajeno)) {
            return publicador(EXCHANGE).publishPendingBatch();
        } finally {
            ajeno.end();
        }
    }

    /**
     * Escribe la fila como lo hace {@code CreateOrderService}: dentro del span del POST, que termina
     * antes de que el publicador la recoja. Devuelve ese span.
     */
    @SuppressWarnings("try") // el scope no se lee: abrirlo y cerrarlo es lo que activa el span
    private Span escritaDentroDelPost(EventEnvelope<OrderCreatedV1> envelope) {
        Span post = tracer.nextSpan().name("POST /orders").start();
        try (Tracer.SpanInScope activo = tracer.withSpan(post)) {
            appendEnTx(envelope);
        } finally {
            post.end();
        }
        return post;
    }

    private void appendEnTx(EventEnvelope<OrderCreatedV1> envelope) {
        OutboxAppender appender = new OutboxAppender(jdbc, tracing);
        tx.executeWithoutResult(s -> appender.append(envelope, "order", envelope.subject()));
    }

    private String traceparentGuardado() {
        return jdbc.queryForObject("SELECT headers->>'traceparent' FROM outbox_event", String.class);
    }

    private static EventEnvelope<OrderCreatedV1> unEvento() {
        UUID orderId = UUID.randomUUID();
        OrderCreatedV1 data = new OrderCreatedV1(
                orderId,
                UUID.randomUUID(),
                List.of(new OrderCreatedV1.Line("SKU-1", 1, new BigDecimal("10.00"))),
                new BigDecimal("10.00"),
                "EUR");
        return EventEnvelope.of(
                "/orderflow/test",
                "order/" + orderId,
                data,
                null,
                null,
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
    }

    /** Los spans terminados, en el orden en que terminaron. */
    private static final class SpansEnMemoria implements SpanExporter {

        private final Queue<SpanData> terminados = new ConcurrentLinkedQueue<>();

        @Override
        public CompletableResultCode export(Collection<SpanData> lote) {
            terminados.addAll(lote);
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode flush() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode shutdown() {
            return CompletableResultCode.ofSuccess();
        }

        List<SpanData> llamados(String nombre) {
            return terminados.stream()
                    .filter(span -> span.getName().equals(nombre))
                    .toList();
        }

        SpanData unicoLlamado(String nombre) {
            List<SpanData> encontrados = llamados(nombre);
            assertThat(encontrados).as("spans llamados '%s'", nombre).hasSize(1);
            return encontrados.get(0);
        }

        SpanData unicoDeTipo(SpanKind tipo) {
            List<SpanData> encontrados =
                    terminados.stream().filter(span -> span.getKind() == tipo).toList();
            assertThat(encontrados).as("spans de tipo %s", tipo).hasSize(1);
            return encontrados.get(0);
        }
    }
}
