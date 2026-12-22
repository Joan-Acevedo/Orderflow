package com.orderflow.messaging.tracing;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.support.micrometer.RabbitMessageReceiverContext;
import org.springframework.amqp.rabbit.support.micrometer.RabbitMessageSenderContext;

import io.micrometer.common.KeyValue;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationFilter;

/**
 * Etiqueta los spans de envío y de consumo con la correlación de la saga (docs/PLAN.md §8.1,
 * ADR-019). Buscando {@code orderflow.correlation_id} en Jaeger salen todas las trazas de una orden:
 * la de la saga y, si venció, la del job de timeout (ADR-020). El span del outbox lleva la misma
 * etiqueta, pero la pone {@code OutboxTracing}: no es una observación.
 *
 * <p>Se lee del header {@code correlationid}, que el {@code OutboxAppender} guarda con cada evento,
 * y no del sobre: el header está antes de parsear el cuerpo, así que también lo lleva el span de un
 * mensaje envenenado. Las copias de retry y de la DLQ conservan el header.
 *
 * <p>Es una etiqueta de alta cardinalidad: va al span, no a las métricas, donde un valor por orden
 * crearía una serie temporal por orden.
 */
public class CorrelationIdObservationFilter implements ObservationFilter {

    /** El header que escribe el {@code OutboxAppender}. */
    static final String HEADER_CORRELATION = "correlationid";

    /** Con prefijo propio para no chocar con las convenciones semánticas de OpenTelemetry. */
    public static final String TAG_CORRELATION = "orderflow.correlation_id";

    @Override
    public Observation.Context map(Observation.Context context) {
        Message mensaje =
                switch (context) {
                    case RabbitMessageSenderContext envio -> envio.getCarrier();
                    case RabbitMessageReceiverContext consumo -> consumo.getCarrier();
                    default -> null;
                };
        if (mensaje != null
                && mensaje.getMessageProperties().getHeader(HEADER_CORRELATION) instanceof String correlacion
                && !correlacion.isBlank()) {
            context.addHighCardinalityKeyValue(KeyValue.of(TAG_CORRELATION, correlacion));
        }
        return context;
    }
}
