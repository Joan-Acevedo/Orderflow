package com.orderflow.messaging;

import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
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

    @Bean
    @ConditionalOnBean(JdbcTemplate.class)
    public OutboxAppender outboxAppender(JdbcTemplate jdbcTemplate) {
        return new OutboxAppender(jdbcTemplate);
    }

    @Bean
    @ConditionalOnProperty("orderflow.outbox.publisher.enabled")
    public OutboxPublisher outboxPublisher(
            JdbcTemplate jdbcTemplate,
            PlatformTransactionManager transactionManager,
            RabbitTemplate rabbitTemplate,
            OutboxProperties properties) {
        // Fail-fast: sin confirms, waitForConfirms lanza en cada tick y NINGÚN evento sale
        // nunca — solo WARNs en el log. Mejor un arranque roto que un outbox mudo.
        if (rabbitTemplate.getConnectionFactory() instanceof CachingConnectionFactory ccf
                && !ccf.isSimplePublisherConfirms()) {
            throw new IllegalStateException(
                    "orderflow.outbox.publisher.enabled=true exige spring.rabbitmq.publisher-confirm-type: simple");
        }
        return new OutboxPublisher(
                jdbcTemplate, new TransactionTemplate(transactionManager), rabbitTemplate, properties);
    }

    @Bean
    @ConditionalOnProperty("orderflow.outbox.publisher.enabled")
    public OutboxPublisherScheduler outboxPublisherScheduler(OutboxPublisher publisher, OutboxProperties properties) {
        return new OutboxPublisherScheduler(publisher, properties);
    }
}
