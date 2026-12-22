package com.orderflow.messaging;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;

import com.orderflow.messaging.outbox.OutboxAppender;
import com.orderflow.messaging.outbox.OutboxMetrics;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * Las métricas del outbox (ADR-021), en todo servicio que tenga outbox y registro de métricas.
 *
 * <p>Sin registro no se muestrea: a diferencia de los contadores del consumo, aquí no hay nada que
 * hacer sin alguien que lo lea, y la consulta correría cada pocos segundos para nadie. Por eso va
 * detrás de las autoconfiguraciones de actuator que crean el {@code MeterRegistry}: las nombra por
 * texto porque esta librería no depende de actuator.
 */
@AutoConfiguration(
        after = OutboxAutoConfiguration.class,
        afterName = {
            "org.springframework.boot.actuate.autoconfigure.metrics.CompositeMeterRegistryAutoConfiguration",
            "org.springframework.boot.actuate.autoconfigure.metrics.export.simple.SimpleMetricsExportAutoConfiguration"
        })
public class OutboxMetricsAutoConfiguration {

    @Bean
    @ConditionalOnBean({OutboxAppender.class, MeterRegistry.class})
    @ConditionalOnMissingBean
    public OutboxMetrics outboxMetrics(JdbcTemplate jdbcTemplate, MeterRegistry meterRegistry) {
        return new OutboxMetrics(jdbcTemplate, meterRegistry, OutboxMetrics.DEFAULT_SAMPLE_INTERVAL);
    }
}
