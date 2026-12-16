package com.orderflow.messaging.retry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.ChannelProxy;
import org.springframework.amqp.rabbit.core.ChannelCallback;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ShutdownSignalException;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * Cómo se lee la cuenta de reintentos, y los dos fallos al publicar que no se pueden provocar a
 * voluntad con un broker real. El recorrido completo, en {@link RetryTierIT}.
 */
class RetrySchedulerTest {

    private final RabbitTemplate rabbit = mock(RabbitTemplate.class);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final RetryScheduler scheduler = new RetryScheduler(rabbit, new RetryProperties(null), meters);

    @Test
    void schedule_siLaConexionSeCaeAlAbrirElCanal_diceQueNoHayCopiaEnVezDeLanzar() {
        // Spring no traduce esta: si subiera, el mensaje se quedaría sin ack ni nack
        when(rabbit.execute(any(ChannelCallback.class)))
                .thenThrow(new AlreadyClosedException(new ShutdownSignalException(true, false, null, null)));

        assertThat(scheduler.schedule("test.retry", conCuenta(null))).isEmpty();
        assertThat(meters.find(RetryScheduler.METRIC_RETRY).counters()).isEmpty();
    }

    @Test
    void schedule_siElBrokerRechazaLaCopia_diceQueNoHayCopia() throws Exception {
        Channel canal = mock(Channel.class); // waitForConfirms devuelve false: el broker hizo nack
        ChannelProxy proxy = mock(ChannelProxy.class);
        when(proxy.getTargetChannel()).thenReturn(canal);
        when(rabbit.execute(any(ChannelCallback.class)))
                .thenAnswer(
                        llamada -> llamada.<ChannelCallback<?>>getArgument(0).doInRabbit(proxy));

        assertThat(scheduler.schedule("test.retry", conCuenta(null))).isEmpty();
        verify(canal).waitForConfirms(anyLong());
        assertThat(meters.find(RetryScheduler.METRIC_RETRY).counters()).isEmpty();
    }

    private static Message conCuenta(Object valor) {
        MessageProperties props = new MessageProperties();
        if (valor != null) {
            props.setHeader(RetryScheduler.HEADER_RETRY_COUNT, valor);
        }
        return new Message(new byte[0], props);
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
}
