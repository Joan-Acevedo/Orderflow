package com.orderflow.messaging;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration;
import org.springframework.boot.autoconfigure.amqp.RabbitProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.context.annotation.Bean;

import com.orderflow.messaging.listener.ListenerInvariantsVerifier;
import com.orderflow.messaging.listener.ManualAckDispatcher;

/**
 * Cablea el consumo de mensajes (tarea 2.5): el ack manual compartido y la verificación del
 * invariante 3 al arrancar.
 *
 * <p>La verificación se activa en cuanto el servicio está conectado al broker, aunque hoy no
 * tenga ningún {@code @RabbitListener}. Es deliberado: la política de consumo es una propiedad
 * del sistema, no de si a este servicio le ha tocado ya consumir, y así el primer listener que
 * alguien añada nace con la configuración correcta en lugar de heredar los defaults.
 */
@AutoConfiguration(after = RabbitAutoConfiguration.class)
public class ListenerAutoConfiguration {

    @Bean
    @ConditionalOnBean(RabbitProperties.class)
    public ListenerInvariantsVerifier listenerInvariantsVerifier(RabbitProperties properties) {
        // Valida en el constructor: si la configuración viola el invariante, el contexto no
        // llega a levantarse y nadie consume con los defaults peligrosos.
        return new ListenerInvariantsVerifier(properties);
    }

    @Bean
    @ConditionalOnBean(RabbitProperties.class)
    public ManualAckDispatcher manualAckDispatcher() {
        return new ManualAckDispatcher();
    }
}
