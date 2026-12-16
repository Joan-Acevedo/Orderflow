package com.orderflow.messaging;

import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

import com.orderflow.messaging.retry.RetryProperties;
import com.orderflow.messaging.topology.OrderflowTopology;

/**
 * Declara la topología AMQP al arrancar (tarea 1.7). El RabbitAdmin de Spring aplica los
 * {@link Declarables} en cada conexión, así que la topología se reconstruye sola tras reiniciar
 * el broker — que es justo lo que necesita la suite de caos.
 *
 * <p>Se puede desactivar con {@code orderflow.topology.declare=false} para los tests que quieran
 * montar su propia topología aislada.
 */
@AutoConfiguration(after = RabbitAutoConfiguration.class)
@EnableConfigurationProperties(RetryProperties.class)
public class TopologyAutoConfiguration {

    @Bean
    @ConditionalOnBean(ConnectionFactory.class)
    @ConditionalOnProperty(name = "orderflow.topology.declare", havingValue = "true", matchIfMissing = true)
    public Declarables orderflowTopology(RetryProperties retry) {
        return OrderflowTopology.declarables(retry.tiers());
    }
}
