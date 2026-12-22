package com.orderflow.messaging.tracing;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.support.micrometer.RabbitMessageReceiverContext;
import org.springframework.amqp.rabbit.support.micrometer.RabbitMessageSenderContext;

import com.rabbitmq.client.impl.LongStringHelper;

import io.micrometer.common.KeyValue;
import io.micrometer.observation.Observation;

/**
 * Qué etiqueta lleva cada span de mensajería. El recorrido real, con los tres servicios y la
 * búsqueda por la etiqueta, en {@code TracePropagationIT} del módulo e2e-tests.
 */
class CorrelationIdObservationFilterTest {

    private static final String CORRELACION = "01JFZQ4T7Y0000000000000000";

    private final CorrelationIdObservationFilter filtro = new CorrelationIdObservationFilter();

    @Test
    void map_alConsumirUnMensajeConCorrelacion_etiquetaElSpanConElla() {
        Observation.Context contexto = filtro.map(new RabbitMessageReceiverContext(conCorrelacion(), "listener"));

        assertThat(contexto.getHighCardinalityKeyValue("orderflow.correlation_id"))
                .isEqualTo(KeyValue.of("orderflow.correlation_id", CORRELACION));
    }

    @Test
    void map_alPublicarUnMensajeConCorrelacion_etiquetaElSpanConElla() {
        // el constructor que usa RabbitTemplate al publicar, con exchange y routing key
        Observation.Context contexto = filtro.map(new RabbitMessageSenderContext(
                conCorrelacion(), "rabbitTemplate", "orderflow.events", "order.created.v1"));

        assertThat(contexto.getHighCardinalityKeyValue("orderflow.correlation_id"))
                .isEqualTo(KeyValue.of("orderflow.correlation_id", CORRELACION));
    }

    @Test
    void map_deUnMensajeSinCorrelacion_noInventaLaEtiqueta() {
        // Un productor de fuera o un mensaje roto: una etiqueta "null" juntaría en Jaeger todas
        // las trazas sin saga bajo un mismo valor
        Observation.Context contexto = filtro.map(
                new RabbitMessageReceiverContext(new Message("{}".getBytes(), new MessageProperties()), "listener"));

        assertThat(contexto.getHighCardinalityKeyValue("orderflow.correlation_id"))
                .isNull();
    }

    /**
     * El filtro corre al cerrar el span, después del {@code basicPublish}. Si lanzara, la excepción
     * saldría de {@code RabbitTemplate.send}: el outbox daría por fallido un evento ya entregado y lo
     * volvería a publicar en cada backoff sin marcarlo nunca.
     */
    @ParameterizedTest
    @MethodSource("correlacionesQueNoSonTexto")
    void map_conUnaCorrelacionQueNoEsTextoUtil_noLanzaNiEtiqueta(Object valor) {
        MessageProperties props = new MessageProperties();
        props.setHeader("correlationid", valor);

        Observation.Context contexto = filtro.map(new RabbitMessageSenderContext(
                new Message("{}".getBytes(), props), "rabbitTemplate", "orderflow.events", "order.created.v1"));

        assertThat(contexto.getHighCardinalityKeyValue("orderflow.correlation_id"))
                .isNull();
    }

    /** Lo que un productor de fuera puede poner en el header, o lo que deja el broker si es muy largo. */
    static Stream<Object> correlacionesQueNoSonTexto() {
        return Stream.of(42, LongStringHelper.asLongString("01JFZQ4T7Y0000000000000000"), "   ");
    }

    @Test
    void map_deUnaObservacionQueNoEsDeMensajeria_laDejaComoEstaba() {
        Observation.Context contexto = filtro.map(new Observation.Context());

        assertThat(contexto.getHighCardinalityKeyValues()).isEmpty();
    }

    private static Message conCorrelacion() {
        MessageProperties props = new MessageProperties();
        props.setHeader("correlationid", CORRELACION);
        return new Message("{}".getBytes(), props);
    }
}
