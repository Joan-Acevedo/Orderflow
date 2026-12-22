package com.orderflow.messaging;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.context.annotation.Bean;

import com.orderflow.messaging.tracing.CorrelationIdObservationFilter;

/**
 * La parte de la traza distribuida que es de OrderFlow y no de Spring (tarea 4.1, ADR-019).
 *
 * <p>Abrir los spans y llevar el {@code traceparent} en los headers lo hace Spring AMQP, con
 * {@code observation-enabled} en el YAML de cada servicio. Aquí solo se añade la correlación de la
 * saga a esos spans. Boot registra cualquier {@code ObservationFilter} del contexto. Sin un tracer en
 * el classpath, el filtro no se usa y no cuesta nada.
 */
@AutoConfiguration
public class TracingAutoConfiguration {

    @Bean
    public CorrelationIdObservationFilter correlationIdObservationFilter() {
        return new CorrelationIdObservationFilter();
    }
}
