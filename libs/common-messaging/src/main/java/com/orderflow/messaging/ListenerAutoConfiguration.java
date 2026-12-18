package com.orderflow.messaging;

import java.time.Clock;

import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration;
import org.springframework.boot.autoconfigure.amqp.RabbitProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

import com.orderflow.messaging.amqp.ConfirmedPublisher;
import com.orderflow.messaging.dlq.DeadLetterPublisher;
import com.orderflow.messaging.listener.ErrorClassifier;
import com.orderflow.messaging.listener.ListenerInvariantsVerifier;
import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.orderflow.messaging.retry.RetryProperties;
import com.orderflow.messaging.retry.RetryScheduler;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * Cablea el consumo de mensajes: el ack manual compartido (tarea 2.5) con su clasificación de
 * errores (tarea 3.1), sus escalones de retry (tarea 3.2) y su DLQ con diagnóstico (tarea 3.3), y
 * la verificación del invariante 3 al arrancar.
 *
 * <p>La verificación se activa en cuanto el servicio está conectado al broker, aunque hoy no
 * tenga ningún {@code @RabbitListener}. Es deliberado: la política de consumo es una propiedad
 * del sistema, no de si a este servicio le ha tocado ya consumir, y así el primer listener que
 * alguien añada nace con la configuración correcta en lugar de heredar los defaults.
 */
@AutoConfiguration(after = RabbitAutoConfiguration.class)
@EnableConfigurationProperties(RetryProperties.class)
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
    public ManualAckDispatcher manualAckDispatcher(
            RabbitTemplate rabbitTemplate, RetryProperties retry, ObjectProvider<MeterRegistry> meterRegistry) {
        // Mismo respaldo que el IdempotentHandler: sin actuator la métrica no se exporta, pero el
        // consumo no puede depender de que alguien la mire.
        MeterRegistry meters = meterRegistry.getIfAvailable(SimpleMeterRegistry::new);
        // un solo publicador con confirm para las dos copias que se apartan antes del ack
        ConfirmedPublisher publisher = new ConfirmedPublisher(rabbitTemplate);
        return new ManualAckDispatcher(
                new ErrorClassifier(),
                new RetryScheduler(publisher, retry, meters),
                new DeadLetterPublisher(publisher, Clock.systemUTC()),
                meters);
    }
}
