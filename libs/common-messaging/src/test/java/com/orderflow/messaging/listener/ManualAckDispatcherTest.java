package com.orderflow.messaging.listener;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

import com.orderflow.messaging.retry.RetryScheduler;
import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ShutdownSignalException;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * Lo único del dispatcher que no se puede provocar a voluntad con un broker real: que el canal
 * se caiga justo entre el commit del efecto y el ack. El resto, en {@link ManualAckDispatcherIT}.
 */
class ManualAckDispatcherTest {

    private static final long TAG = 7;

    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final ManualAckDispatcher dispatcher =
            new ManualAckDispatcher(new ErrorClassifier(), mock(RetryScheduler.class), meters);
    private final Channel channel = mock(Channel.class);

    @Test
    void dispatch_siSeCaeElCanalAlConfirmar_noLoTrataComoUnFalloDelConsumidor() throws Exception {
        MessageProperties props = new MessageProperties();
        props.setDeliveryTag(TAG);
        doThrow(new AlreadyClosedException(new ShutdownSignalException(true, false, null, null)))
                .when(channel)
                .basicAck(TAG, false);

        // el efecto ya comiteó: RabbitMQ reentregará el mensaje y la idempotencia lo descartará
        assertThatThrownBy(() -> dispatcher.dispatch("test.ack", new Message(new byte[0], props), channel, m -> {}))
                .isInstanceOf(AlreadyClosedException.class);

        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
        assertThat(meters.find(ManualAckDispatcher.METRIC_FAILURES).counters()).isEmpty();
    }
}
