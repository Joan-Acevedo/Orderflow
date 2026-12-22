package com.orderflow.messaging.outbox;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.orderflow.messaging.tracing.CorrelationIdObservationFilter;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;

/**
 * Une la traza a través del outbox (tarea 4.2, ADR-020). El publicador corre en su propio hilo, más
 * tarde, así que el contexto de quien escribió la fila viaja con ella en {@code outbox_event.headers}.
 *
 * <p>Al escribir, {@link #currentContext()} da los campos de propagación del span activo. Al publicar,
 * {@link #startPublishSpan} abre un span que tiene ese contexto como padre. Mientras está activo, el
 * span de envío de Spring AMQP cuelga de él.
 *
 * <p><b>La traza nunca impide escribir ni publicar.</b> Si algo de esto falla, la fila se guarda sin
 * contexto o el span empieza una traza nueva, y queda un WARN. Una excepción aquí tumbaría la
 * transacción de negocio o la del lote entero.
 *
 * <p>Con el trazado apagado ({@code management.tracing.enabled: false}, como en los IT de cada
 * servicio) Boot sigue dando un tracer de verdad, pero su propagador no escribe nada: no se guarda
 * contexto y cada span del outbox es raíz y no se exporta. Sin tracer en el contexto (los tests de
 * {@code common-messaging}) se usa {@link #NOOP}.
 */
public final class OutboxTracing {

    private static final Logger log = LoggerFactory.getLogger(OutboxTracing.class);

    public static final OutboxTracing NOOP = new OutboxTracing(Tracer.NOOP, Propagator.NOOP);

    /** Seguido del tipo de evento, que es de cardinalidad baja: un nombre por tipo en Jaeger. */
    static final String SPAN_NAME_PREFIX = "outbox publish ";

    public static final String TAG_ID = "orderflow.outbox.id";
    public static final String TAG_EVENT_TYPE = "orderflow.outbox.event_type";
    /** 1 en el primer envío. Cada reintento es otro span bajo el mismo padre. */
    public static final String TAG_ATTEMPT = "orderflow.outbox.attempt";

    /** El header que escribe el {@link OutboxAppender} y que lee el filtro de la 4.1. */
    private static final String HEADER_CORRELATION = "correlationid";

    private final Tracer tracer;
    private final Propagator propagator;

    public OutboxTracing(Tracer tracer, Propagator propagator) {
        this.tracer = tracer;
        this.propagator = propagator;
    }

    /**
     * Los campos de propagación del span activo ({@code traceparent}, y {@code tracestate} y
     * {@code baggage} si los hay). Vacío si no hay span activo o si no se pueden leer.
     */
    Map<String, String> currentContext() {
        try {
            TraceContext activo = tracer.currentTraceContext().context();
            if (activo == null) {
                return Map.of();
            }
            Map<String, String> campos = new LinkedHashMap<>();
            propagator.inject(activo, campos, Map::put);
            return campos;
        } catch (RuntimeException e) {
            log.warn("outbox: no se pudo leer el contexto de traza; el evento se publicará en una traza nueva", e);
            return Map.of();
        }
    }

    /**
     * Si el header es un campo de propagación. Esos no se copian al mensaje: el {@code traceparent}
     * del mensaje lo escribe Spring AMQP con el contexto del span de envío (ADR-019).
     */
    boolean isPropagationField(String header) {
        return propagator.fields().contains(header);
    }

    /**
     * Abre el span de la publicación de una fila, hijo del contexto guardado con ella. Sin contexto
     * guardado, con uno ilegible o con unos headers que no se pueden leer, el span empieza una traza.
     */
    @SuppressWarnings("try") // el scope no se lee: abrirlo y cerrarlo es lo que vacía el contexto
    Span startPublishSpan(UUID id, String eventType, int attempt, Map<String, String> headers) {
        // Sin ningún span activo: extract parte del contexto del hilo, y un traceparent ilegible
        // heredaría el que hubiera en vez de abrir una raíz
        try (Tracer.SpanInScope vacio = tracer.withSpan(null)) {
            Span.Builder builder = propagator.fields().stream().anyMatch(headers::containsKey)
                    ? propagator.extract(headers, Map::get)
                    : tracer.spanBuilder().setNoParent();
            builder.name(SPAN_NAME_PREFIX + eventType)
                    .tag(TAG_ID, id.toString())
                    .tag(TAG_EVENT_TYPE, eventType)
                    .tag(TAG_ATTEMPT, attempt);
            String correlacion = headers.get(HEADER_CORRELATION);
            if (correlacion != null && !correlacion.isBlank()) {
                // la misma etiqueta que los spans de envío y consumo: la saga entera sale en una búsqueda
                builder.tag(CorrelationIdObservationFilter.TAG_CORRELATION, correlacion);
            }
            return builder.start();
        } catch (RuntimeException e) {
            // p. ej. una fila con headers 'null': su envío fallará después, con backoff, como cualquier otro
            log.warn("outbox: no se pudo restaurar el contexto de traza de {}; se publica en una traza nueva", id, e);
            return tracer.spanBuilder()
                    .setNoParent()
                    .name(SPAN_NAME_PREFIX + eventType)
                    .start();
        }
    }

    /** Deja el span activo en el hilo hasta que se cierre el scope. */
    Tracer.SpanInScope activate(Span span) {
        return tracer.withSpan(span);
    }
}
