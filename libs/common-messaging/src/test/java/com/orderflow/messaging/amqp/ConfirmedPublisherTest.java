package com.orderflow.messaging.amqp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.ChannelProxy;
import org.springframework.amqp.rabbit.core.ChannelCallback;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.support.RabbitExceptionTranslator;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Return;
import com.rabbitmq.client.ReturnCallback;
import com.rabbitmq.client.ReturnListener;
import com.rabbitmq.client.ShutdownSignalException;

/**
 * Los fallos al publicar que no se pueden provocar a voluntad con un broker real. Que una cola o
 * un exchange inexistentes acaben en {@code false}, en {@code RetryTierIT} y {@code DeadLetterIT}.
 */
class ConfirmedPublisherTest {

    private final RabbitTemplate rabbit = mock(RabbitTemplate.class);
    private final Channel canal = mock(Channel.class);
    private final ConfirmedPublisher publisher = new ConfirmedPublisher(rabbit);

    @BeforeEach
    void elCanalRealEsElMock() {
        ChannelProxy proxy = mock(ChannelProxy.class);
        when(proxy.getTargetChannel()).thenReturn(canal);
        // como RabbitTemplate: lo que lance el callback sale traducido a AmqpException
        when(rabbit.execute(any(ChannelCallback.class))).thenAnswer(llamada -> {
            try {
                return llamada.<ChannelCallback<?>>getArgument(0).doInRabbit(proxy);
            } catch (Exception e) {
                throw RabbitExceptionTranslator.convertRabbitAccessException(e);
            }
        });
    }

    @Test
    void publish_siNoLlegaElConfirmATiempo_descartaElCanalParaQueNadieLoReutilice() throws Exception {
        // con el confirm pendiente, el canal volvería a la caché y un return o un nack tardío
        // haría fallar la siguiente publicación, que sí había llegado
        when(canal.waitForConfirms(anyLong())).thenThrow(new TimeoutException("sin confirm"));

        assertThat(publisher.publish("orderflow.dlx", "q.x.dlq", unMensaje())).isFalse();
        verify(canal).abort();
    }

    @Test
    void publish_conConfirmONack_noDescartaElCanal() throws Exception {
        when(canal.waitForConfirms(anyLong())).thenReturn(false);

        publisher.publish("orderflow.dlx", "q.x.dlq", unMensaje());

        // el broker contestó: no queda nada pendiente y el canal sirve
        verify(canal, never()).abort();
    }

    @Test
    void publish_siLaConexionSeCaeAlAbrirElCanal_devuelveFalseEnVezDeLanzar() {
        // Spring no traduce esta: si subiera, el mensaje del consumidor se quedaría sin ack ni nack
        when(rabbit.execute(any(ChannelCallback.class)))
                .thenThrow(new AlreadyClosedException(new ShutdownSignalException(true, false, null, null)));

        assertThat(publisher.publish("orderflow.dlx", "q.x.dlq", unMensaje())).isFalse();
    }

    @Test
    void publish_siElBrokerHaceNack_devuelveFalse() throws Exception {
        when(canal.waitForConfirms(anyLong())).thenReturn(false);

        assertThat(publisher.publish("orderflow.dlx", "q.x.dlq", unMensaje())).isFalse();
        verify(canal).waitForConfirms(anyLong());
    }

    @Test
    void publish_siElBrokerDevuelveElMensajeAunqueLoConfirme_devuelveFalse() throws Exception {
        // sin cola que case, el broker descarta el mensaje y aun así lo CONFIRMA: lo único que
        // avisa es la devolución por mandatory, que llega antes del confirm
        AtomicReference<ReturnCallback> escuchando = new AtomicReference<>();
        when(canal.addReturnListener(any(ReturnCallback.class))).thenAnswer(llamada -> {
            escuchando.set(llamada.getArgument(0));
            return mock(ReturnListener.class);
        });
        doAnswer(llamada -> {
                    escuchando
                            .get()
                            .handle(new Return(
                                    312, "NO_ROUTE", "orderflow.dlx", "q.x.dlq", null, llamada.getArgument(4)));
                    return null;
                })
                .when(canal)
                .basicPublish(anyString(), anyString(), anyBoolean(), any(AMQP.BasicProperties.class), any());
        when(canal.waitForConfirms(anyLong())).thenReturn(true);

        assertThat(publisher.publish("orderflow.dlx", "q.x.dlq", unMensaje())).isFalse();
    }

    @Test
    void publish_conConfirmYSinDevolucion_devuelveTrue() throws Exception {
        when(canal.waitForConfirms(anyLong())).thenReturn(true);

        assertThat(publisher.publish("orderflow.dlx", "q.x.dlq", unMensaje())).isTrue();
        verify(canal).basicPublish(anyString(), anyString(), eq(true), any(), any());
    }

    private static Message unMensaje() {
        return new Message(new byte[0], new MessageProperties());
    }
}
