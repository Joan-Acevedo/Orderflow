package com.orderflow.e2e;

import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

import com.orderflow.messaging.tracing.CorrelationIdObservationFilter;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SpanExporter;

/**
 * Hace de Jaeger en el e2e: recibe los spans que exportan los tres servicios de la pila (ADR-019).
 * {@link OrderflowStack} la registra en cada contexto como un {@code SpanExporter} más, y apaga el
 * envío OTLP. Así la suite no depende de que haya un Jaeger escuchando, ni manda a él sus trazas.
 *
 * <p>Es una sola para los tres contextos. El servicio de cada span se distingue por su
 * {@code service.name}.
 */
final class TrazasEnMemoria implements SpanExporter {

    private static final AttributeKey<String> CORRELACION =
            AttributeKey.stringKey(CorrelationIdObservationFilter.TAG_CORRELATION);

    private final Queue<SpanData> spans = new ConcurrentLinkedQueue<>();

    @Override
    public CompletableResultCode export(Collection<SpanData> lote) {
        spans.addAll(lote);
        return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode flush() {
        return CompletableResultCode.ofSuccess();
    }

    /**
     * No cierra nada. Al cerrar un contexto, OpenTelemetry apaga sus exportadores, y la suite de caos
     * apaga y vuelve a levantar payment-service: si esto dejara de aceptar spans, los otros dos
     * servicios perderían los suyos.
     */
    @Override
    public CompletableResultCode shutdown() {
        return CompletableResultCode.ofSuccess();
    }

    /** Los spans de mensajería y de outbox de una saga, de cualquier servicio. */
    List<SpanData> deLaCorrelacion(String correlacion) {
        return spans.stream()
                .filter(span -> correlacion.equals(span.getAttributes().get(CORRELACION)))
                .toList();
    }

    /** Todos los spans de una traza, también los que no llevan la correlación, como el del POST. */
    List<SpanData> deLaTraza(String traceId) {
        return spans.stream().filter(span -> traceId.equals(span.getTraceId())).toList();
    }
}
