package com.orderflow.messaging.listener;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

import com.orderflow.messaging.dlq.DeadLetterPublisher;
import com.orderflow.messaging.dlq.DeadLetterReason;
import com.orderflow.messaging.retry.RetryScheduler;
import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ShutdownSignalException;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * Lo que no se puede provocar a voluntad con un broker real: que el canal se caiga justo entre el
 * commit del efecto y el ack, y qué se hace con el original según quede o no a salvo su copia. El
 * resto, en {@link ManualAckDispatcherIT}, {@code RetryTierIT} y {@code DeadLetterIT}.
 */
class ManualAckDispatcherTest {

    private static final long TAG = 7;
    private static final String CONSUMER = "test.ack";

    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final RetryScheduler retry = mock(RetryScheduler.class);
    private final DeadLetterPublisher deadLetters = mock(DeadLetterPublisher.class);
    private final ManualAckDispatcher dispatcher =
            new ManualAckDispatcher(new ErrorClassifier(), retry, deadLetters, meters);
    private final Channel channel = mock(Channel.class);
    private final Message message = conTag();

    @Test
    void dispatch_siSeCaeElCanalAlConfirmar_noLoTrataComoUnFalloDelConsumidor() throws Exception {
        doThrow(new AlreadyClosedException(new ShutdownSignalException(true, false, null, null)))
                .when(channel)
                .basicAck(TAG, false);

        // el efecto ya comiteó: RabbitMQ reentregará el mensaje y la idempotencia lo descartará
        assertThatThrownBy(() -> dispatcher.dispatch(CONSUMER, message, channel, m -> {}))
                .isInstanceOf(AlreadyClosedException.class);

        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
        assertThat(meters.find(ManualAckDispatcher.METRIC_FAILURES).counters()).isEmpty();
    }

    @Test
    void dispatch_conFalloPermanenteYCopiaEnLaDlq_confirmaElOriginal() throws Exception {
        when(deadLetters.publish(eq(message), eq(DeadLetterReason.PERMANENT), any()))
                .thenReturn(true);

        dispatcher.dispatch(CONSUMER, message, channel, m -> {
            throw new IllegalArgumentException("roto");
        });

        verify(channel).basicAck(TAG, false);
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    @Test
    void dispatch_siLaCopiaALaDlqNoQuedaASalvo_rechazaElOriginalParaQueLoLleveElDlxDeLaCola() throws Exception {
        when(deadLetters.publish(any(), any(), any())).thenReturn(false);

        dispatcher.dispatch(CONSUMER, message, channel, m -> {
            throw new IllegalArgumentException("roto");
        });

        // confirmarlo aquí lo borraría sin que hubiera copia en ningún sitio
        verify(channel).basicNack(TAG, false, false);
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
    }

    @Test
    void dispatch_siPrepararLaCopiaALaDlqLanza_rechazaElOriginalEnVezDeDejarloSinRespuesta() throws Exception {
        // con ack manual, una excepción que suba deja el mensaje sin ack ni nack ocupando un hueco
        // del prefetch hasta que se cierre el canal
        when(deadLetters.publish(any(), any(), any())).thenThrow(new IllegalStateException("toString roto"));

        dispatcher.dispatch(CONSUMER, message, channel, m -> {
            throw new IllegalArgumentException("roto");
        });

        verify(channel).basicNack(TAG, false, false);
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
    }

    @Test
    void dispatch_conFalloTransitorioSinReintentosPorGastar_vaALaDlqComoAgotado() throws Exception {
        when(retry.exhausted(message)).thenReturn(true);
        when(deadLetters.publish(any(), any(), any())).thenReturn(true);

        dispatcher.dispatch(CONSUMER, message, channel, m -> {
            throw new IllegalStateException("la base no responde");
        });

        verify(deadLetters).publish(eq(message), eq(DeadLetterReason.RETRIES_EXHAUSTED), any());
        verify(retry, never()).schedule(any(), any());
        verify(channel).basicAck(TAG, false);
    }

    @Test
    void dispatch_conFalloTransitorioCuyaCopiaDeRetryNoQuedaASalvo_vaALaDlqComoRetryNoDisponible() throws Exception {
        when(retry.schedule(CONSUMER, message)).thenReturn(Optional.empty());
        when(deadLetters.publish(any(), any(), any())).thenReturn(true);

        dispatcher.dispatch(CONSUMER, message, channel, m -> {
            throw new IllegalStateException("la base no responde");
        });

        verify(deadLetters).publish(eq(message), eq(DeadLetterReason.RETRY_UNAVAILABLE), any());
        verify(channel).basicAck(TAG, false);
    }

    @Test
    void dispatch_conFalloTransitorioYCopiaEnSuEscalon_confirmaSinPasarPorLaDlq() throws Exception {
        when(retry.schedule(CONSUMER, message)).thenReturn(Optional.of("5s"));

        dispatcher.dispatch(CONSUMER, message, channel, m -> {
            throw new IllegalStateException("la base no responde");
        });

        verify(channel).basicAck(TAG, false);
        verify(deadLetters, never()).publish(any(), any(), any());
    }

    private static Message conTag() {
        MessageProperties props = new MessageProperties();
        props.setDeliveryTag(TAG);
        return new Message(new byte[0], props);
    }
}
