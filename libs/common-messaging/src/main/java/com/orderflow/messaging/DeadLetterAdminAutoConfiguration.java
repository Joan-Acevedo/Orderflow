package com.orderflow.messaging;

import java.time.Clock;

import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration;
import org.springframework.boot.autoconfigure.amqp.RabbitConnectionDetails;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

import com.orderflow.messaging.amqp.ConfirmedPublisher;
import com.orderflow.messaging.dlq.DeadLetterAdminProperties;
import com.orderflow.messaging.dlq.DeadLetterBrowser;
import com.orderflow.messaging.dlq.DeadLetterReplayer;

/**
 * Peek y replay de las DLQ (tarea 3.4, ADR-013). Solo los cablea quien pone {@code
 * orderflow.dlq.admin.enabled=true}: la librería no expone endpoints, y un servicio que solo
 * consume no tiene por qué cargar con el cliente de la API de management.
 */
@AutoConfiguration(after = RabbitAutoConfiguration.class)
@ConditionalOnProperty(name = "orderflow.dlq.admin.enabled", havingValue = "true")
@EnableConfigurationProperties(DeadLetterAdminProperties.class)
public class DeadLetterAdminAutoConfiguration {

    @Bean
    @ConditionalOnBean(RabbitConnectionDetails.class)
    public DeadLetterBrowser deadLetterBrowser(DeadLetterAdminProperties properties, RabbitConnectionDetails rabbit) {
        // las de la conexión AMQP, y no unas aparte: un secreto menos que repartir (invariante 9)
        return new DeadLetterBrowser(
                properties.managementUrl(), rabbit.getVirtualHost(), rabbit.getUsername(), rabbit.getPassword());
    }

    @Bean
    @ConditionalOnBean({RabbitTemplate.class, AmqpAdmin.class})
    public DeadLetterReplayer deadLetterReplayer(RabbitTemplate rabbitTemplate, AmqpAdmin amqpAdmin) {
        return new DeadLetterReplayer(
                rabbitTemplate, amqpAdmin, new ConfirmedPublisher(rabbitTemplate), Clock.systemUTC());
    }
}
