package com.orderflow.messaging.outbox;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuración del outbox. El publicador exige {@code spring.rabbitmq.publisher-confirm-type:
 * simple}: sin confirms no hay garantía de que el broker recibió el evento.
 */
@ConfigurationProperties("orderflow.outbox")
public record OutboxProperties(
        Publisher publisher, String exchange, int batchSize, Duration confirmTimeout, Duration maxBackoff) {

    public record Publisher(boolean enabled, Duration pollInterval) {
        public Publisher {
            pollInterval = pollInterval != null ? pollInterval : Duration.ofMillis(200);
        }
    }

    public OutboxProperties {
        publisher = publisher != null ? publisher : new Publisher(false, null);
        exchange = exchange != null ? exchange : "orderflow.events";
        batchSize = batchSize > 0 ? batchSize : 100;
        confirmTimeout = confirmTimeout != null ? confirmTimeout : Duration.ofSeconds(5);
        maxBackoff = maxBackoff != null ? maxBackoff : Duration.ofMinutes(5);
    }
}
