package com.orderflow.messaging;

import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.orderflow.messaging.outbox.OutboxAppender;
import com.orderflow.messaging.outbox.OutboxProperties;
import com.orderflow.messaging.outbox.OutboxPublisher;
import com.orderflow.messaging.outbox.OutboxPublisherScheduler;
import com.orderflow.messaging.outbox.OutboxTracing;

import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;

/**
 * Cablea el outbox en el servicio anfitrión. El appender aparece con solo tener DataSource;
 * el publicador se activa con {@code orderflow.outbox.publisher.enabled: true} y requiere
 * {@code spring.rabbitmq.publisher-confirm-type: simple}.
 */
// after: @ConditionalOnBean solo ve beans ya registrados — sin este orden, la condición
// se evaluaría antes de que exista el JdbcTemplate y el appender no se crearía nunca.
@AutoConfiguration(after = {JdbcTemplateAutoConfiguration.class, RabbitAutoConfiguration.class})
@EnableConfigurationProperties(OutboxProperties.class)
public class OutboxAutoConfiguration {

    /**
     * Con el tracer y el propagador de Boot (ADR-020). Boot los registra aunque el trazado esté
     * apagado: entonces el propagador no escribe nada y no se guarda contexto. Sin ellos (los tests de
     * esta librería, que no tienen actuator) se usan los NOOP.
     *
     * <p>{@code getIfAvailable} y no {@code getIfUnique}: con dos tracers, el arranque falla. Caer a
     * NOOP sin avisar partiría la traza y solo lo vería el e2e.
     */
    @Bean
    @ConditionalOnMissingBean
    public OutboxTracing outboxTracing(ObjectProvider<Tracer> tracer, ObjectProvider<Propagator> propagator) {
        return new OutboxTracing(
                tracer.getIfAvailable(() -> Tracer.NOOP), propagator.getIfAvailable(() -> Propagator.NOOP));
    }

    @Bean
    @ConditionalOnBean(JdbcTemplate.class)
    public OutboxAppender outboxAppender(JdbcTemplate jdbcTemplate, OutboxTracing outboxTracing) {
        return new OutboxAppender(jdbcTemplate, outboxTracing);
    }

    @Bean
    @ConditionalOnProperty("orderflow.outbox.publisher.enabled")
    public OutboxPublisher outboxPublisher(
            JdbcTemplate jdbcTemplate,
            PlatformTransactionManager transactionManager,
            RabbitTemplate rabbitTemplate,
            OutboxProperties properties,
            OutboxTracing outboxTracing) {
        // Fail-fast: sin confirms, waitForConfirms lanza en cada tick y NINGÚN evento sale
        // nunca — solo WARNs en el log. Mejor un arranque roto que un outbox mudo.
        if (rabbitTemplate.getConnectionFactory() instanceof CachingConnectionFactory ccf
                && !ccf.isSimplePublisherConfirms()) {
            throw new IllegalStateException(
                    "orderflow.outbox.publisher.enabled=true exige spring.rabbitmq.publisher-confirm-type: simple");
        }
        return new OutboxPublisher(
                jdbcTemplate, new TransactionTemplate(transactionManager), rabbitTemplate, properties, outboxTracing);
    }

    @Bean
    @ConditionalOnProperty("orderflow.outbox.publisher.enabled")
    public OutboxPublisherScheduler outboxPublisherScheduler(OutboxPublisher publisher, OutboxProperties properties) {
        return new OutboxPublisherScheduler(publisher, properties);
    }
}
