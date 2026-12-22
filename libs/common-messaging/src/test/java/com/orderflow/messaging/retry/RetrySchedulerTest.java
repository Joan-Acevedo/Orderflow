package com.orderflow.messaging.retry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

import com.orderflow.messaging.amqp.ConfirmedPublisher;
import com.orderflow.messaging.amqp.OriginHeaders;
import com.orderflow.messaging.topology.OrderflowTopology;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * Cómo se lee la cuenta de reintentos, qué lleva la copia que espera y qué pasa si no queda a
 * salvo. El recorrido completo, en {@link RetryTierIT}; los fallos al publicar, en {@code
 * ConfirmedPublisherTest}.
 */
class RetrySchedulerTest {

    private static final String COLA = "q.test.retry";
    private static final String TIPO = "test.retry.v1";

    private final ConfirmedPublisher publisher = mock(ConfirmedPublisher.class);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final RetryScheduler scheduler = new RetryScheduler(publisher, new RetryProperties(null), meters);

    @Test
    void schedule_siLaCopiaNoQuedaASalvo_diceQueNoHayCopiaYNoCuentaReintento() {
        when(publisher.publish(anyString(), anyString(), any(Message.class))).thenReturn(false);

        assertThat(scheduler.schedule("test.retry", recibido(OrderflowTopology.EXCHANGE_EVENTS, TIPO)))
                .isEmpty();
        assertThat(meters.find(RetryScheduler.METRIC_RETRY).counters()).isEmpty();
    }

    @Test
    void registerMeters_deUnConsumidor_dejaUnContadorACeroPorEscalon() {
        scheduler.registerMeters("test.retry");

        // sin un 0 previo, increase() no vería el primer reintento de un escalón (ADR-021)
        assertThat(meters.find(RetryScheduler.METRIC_RETRY)
                        .tag("consumer", "test.retry")
                        .counters())
                .allSatisfy(c -> assertThat(c.count()).isZero())
                .extracting(c -> c.getId().getTag("tier"))
                .containsExactlyInAnyOrder("5s", "30s", "2m", "10m");
    }

    @Test
    void schedule_enElPrimerReintento_grabaEnLaCopiaDondeSePublicoElMensaje() {
        when(publisher.publish(anyString(), anyString(), any(Message.class))).thenReturn(true);

        scheduler.schedule("test.retry", recibido(OrderflowTopology.EXCHANGE_EVENTS, TIPO));

        // al volver llegará por orderflow.retry-return con la cola como routing key: sin esto, la
        // DLQ y el replay de la 3.4 ya no sabrían a dónde se publicó
        assertThat(copiaPublicada().getMessageProperties().getHeaders())
                .containsEntry(OriginHeaders.HEADER_EXCHANGE, OrderflowTopology.EXCHANGE_EVENTS)
                .containsEntry(OriginHeaders.HEADER_ROUTING_KEY, TIPO);
    }

    @Test
    void schedule_deUnMensajeQueYaVolvioDeUnEscalon_conservaElOrigenQueTrae() {
        when(publisher.publish(anyString(), anyString(), any(Message.class))).thenReturn(true);
        Message vuelta = recibido(OrderflowTopology.EXCHANGE_RETRY_RETURN, COLA);
        vuelta.getMessageProperties().setHeader(OriginHeaders.HEADER_EXCHANGE, OrderflowTopology.EXCHANGE_EVENTS);
        vuelta.getMessageProperties().setHeader(OriginHeaders.HEADER_ROUTING_KEY, TIPO);
        vuelta.getMessageProperties().setHeader(RetryScheduler.HEADER_RETRY_COUNT, 1);

        scheduler.schedule("test.retry", vuelta);

        assertThat(copiaPublicada().getMessageProperties().getHeaders())
                .containsEntry(OriginHeaders.HEADER_EXCHANGE, OrderflowTopology.EXCHANGE_EVENTS)
                .containsEntry(OriginHeaders.HEADER_ROUTING_KEY, TIPO)
                .containsEntry(RetryScheduler.HEADER_RETRY_COUNT, 2);
    }

    @Test
    void schedule_deUnMensajeQueVolvioDeUnEscalon_noArrastraElRetryCountDeSpring() {
        when(publisher.publish(anyString(), anyString(), any(Message.class))).thenReturn(true);
        Message vuelta = recibido(OrderflowTopology.EXCHANGE_RETRY_RETURN, COLA);
        vuelta.getMessageProperties().setHeader(RetryScheduler.HEADER_RETRY_COUNT, 1);
        // Spring AMQP 3.2 lo deriva del x-death al recibir y lo publica como header retry-count;
        // se quedaría en 1 para siempre, contradiciendo a x-retry-count
        vuelta.getMessageProperties().setRetryCount(1);

        scheduler.schedule("test.retry", vuelta);

        assertThat(copiaPublicada().getMessageProperties().getRetryCount()).isZero();
    }

    @Test
    void exhausted_conTantosReintentosComoEscalones_esTrue() {
        Message agotado = recibido(OrderflowTopology.EXCHANGE_RETRY_RETURN, COLA);
        agotado.getMessageProperties().setHeader(RetryScheduler.HEADER_RETRY_COUNT, 4);

        assertThat(scheduler.exhausted(agotado)).isTrue();
    }

    @Test
    void exhausted_conReintentosPorGastar_esFalse() {
        Message vuelta = recibido(OrderflowTopology.EXCHANGE_RETRY_RETURN, COLA);
        vuelta.getMessageProperties().setHeader(RetryScheduler.HEADER_RETRY_COUNT, 3);

        assertThat(scheduler.exhausted(vuelta)).isFalse();
        assertThat(scheduler.exhausted(recibido(OrderflowTopology.EXCHANGE_EVENTS, TIPO)))
                .isFalse();
    }

    @Test
    void retryCountOf_sinHeader_esCero() {
        assertThat(RetryScheduler.retryCountOf(conCuenta(null))).isZero();
    }

    @Test
    void retryCountOf_conCualquierEntero_loLee() {
        // otro cliente AMQP puede codificar el mismo 3 como long
        assertThat(RetryScheduler.retryCountOf(conCuenta(3))).isEqualTo(3);
        assertThat(RetryScheduler.retryCountOf(conCuenta(3L))).isEqualTo(3);
    }

    @Test
    void retryCountOf_conUnValorQueNoEsUnaCuenta_empiezaDeCero() {
        // la UI de management manda los headers como texto, y un mensaje republicado a mano no
        // debe reventar el consumidor ni elegir un escalón que no existe
        assertThat(RetryScheduler.retryCountOf(conCuenta("2"))).isZero();
        assertThat(RetryScheduler.retryCountOf(conCuenta(-1))).isZero();
    }

    // ---------- apoyo ----------

    private static Message recibido(String exchange, String routingKey) {
        MessageProperties props = new MessageProperties();
        props.setConsumerQueue(COLA);
        props.setReceivedExchange(exchange);
        props.setReceivedRoutingKey(routingKey);
        return new Message(new byte[0], props);
    }

    private static Message conCuenta(Object valor) {
        MessageProperties props = new MessageProperties();
        if (valor != null) {
            props.setHeader(RetryScheduler.HEADER_RETRY_COUNT, valor);
        }
        return new Message(new byte[0], props);
    }

    private Message copiaPublicada() {
        ArgumentCaptor<Message> copia = ArgumentCaptor.forClass(Message.class);
        verify(publisher).publish(anyString(), anyString(), copia.capture());
        return copia.getValue();
    }
}
