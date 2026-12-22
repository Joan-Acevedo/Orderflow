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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

import com.orderflow.messaging.dlq.DeadLetterPublisher;
import com.orderflow.messaging.dlq.DeadLetterReason;
import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.retry.RetryScheduler;
import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ShutdownSignalException;

import io.micrometer.core.instrument.Counter;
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
        // las series existen desde el primer mensaje (a cero); lo que no puede haber es un fallo contado
        assertThat(sumaDe(ManualAckDispatcher.METRIC_FAILURES)).isZero();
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

    // ---------- desenlaces en orderflow.messages.processed (docs/PLAN.md §8.2) ----------

    @Test
    void dispatch_conFalloTransitorioYCopiaEnSuEscalon_loCuentaComoRetry() throws Exception {
        when(retry.schedule(CONSUMER, message)).thenReturn(Optional.of("5s"));

        dispatcher.dispatch(CONSUMER, message, channel, m -> {
            throw new IllegalStateException("la base no responde");
        });

        assertThat(desenlaces(IdempotentHandler.RESULT_RETRY)).isEqualTo(1);
        assertThat(desenlaces(IdempotentHandler.RESULT_DLQ)).isZero();
    }

    @Test
    void dispatch_conFalloPermanente_loCuentaComoDlq() throws Exception {
        when(deadLetters.publish(any(), any(), any())).thenReturn(true);

        dispatcher.dispatch(CONSUMER, message, channel, m -> {
            throw new IllegalArgumentException("roto");
        });

        assertThat(desenlaces(IdempotentHandler.RESULT_DLQ)).isEqualTo(1);
        assertThat(desenlaces(IdempotentHandler.RESULT_RETRY)).isZero();
    }

    @Test
    void dispatch_conFalloTransitorioCuyaCopiaDeRetryNoQuedaASalvo_loCuentaComoDlqYNoComoRetry() throws Exception {
        when(retry.schedule(CONSUMER, message)).thenReturn(Optional.empty());
        when(deadLetters.publish(any(), any(), any())).thenReturn(true);

        dispatcher.dispatch(CONSUMER, message, channel, m -> {
            throw new IllegalStateException("la base no responde");
        });

        // no quedó esperando en ningún escalón: contarlo como retry diría que va a volver
        assertThat(desenlaces(IdempotentHandler.RESULT_RETRY)).isZero();
        assertThat(desenlaces(IdempotentHandler.RESULT_DLQ)).isEqualTo(1);
    }

    @Test
    void dispatch_siLaCopiaALaDlqNoQuedaASalvo_tambienLoCuentaComoDlq() throws Exception {
        when(deadLetters.publish(any(), any(), any())).thenReturn(false);

        dispatcher.dispatch(CONSUMER, message, channel, m -> {
            throw new IllegalArgumentException("roto");
        });

        // sale por el DLX de la cola: sin diagnóstico, pero acaba igual en la DLQ
        verify(channel).basicNack(TAG, false, false);
        assertThat(desenlaces(IdempotentHandler.RESULT_DLQ)).isEqualTo(1);
    }

    @Test
    void dispatch_sinFallo_noCuentaNingunDesenlace() throws Exception {
        dispatcher.dispatch(CONSUMER, message, channel, m -> {});

        // ok y duplicate los cuenta el IdempotentHandler, que es quien sabe cuál de los dos fue
        assertThat(sumaDe(IdempotentHandler.METRIC_PROCESSED)).isZero();
    }

    @Test
    void registerConsumer_sinNingunMensaje_registraTodasSusSeriesACero() {
        dispatcher.registerConsumer(CONSUMER);

        // sin un 0 previo, rate() no vería el primer fallo ni el primer reintento (ADR-021)
        assertThat(meters.find(IdempotentHandler.METRIC_PROCESSED)
                        .tag("consumer", CONSUMER)
                        .counters())
                .extracting(c -> c.getId().getTag("result"))
                .containsExactlyInAnyOrder(
                        IdempotentHandler.RESULT_OK,
                        IdempotentHandler.RESULT_DUPLICATE,
                        IdempotentHandler.RESULT_RETRY,
                        IdempotentHandler.RESULT_DLQ);
        assertThat(meters.find(ManualAckDispatcher.METRIC_FAILURES)
                        .tag("consumer", CONSUMER)
                        .counters())
                .extracting(c -> c.getId().getTag("kind"))
                .containsExactlyInAnyOrder(ManualAckDispatcher.KIND_TRANSIENT, ManualAckDispatcher.KIND_PERMANENT);
        assertThat(sumaDe(IdempotentHandler.METRIC_PROCESSED)).isZero();
        assertThat(sumaDe(ManualAckDispatcher.METRIC_FAILURES)).isZero();
        verify(retry).registerMeters(CONSUMER);
    }

    @Test
    void dispatch_variosMensajesDelMismoConsumidor_registraSusSeriesUnaSolaVez() throws Exception {
        dispatcher.dispatch(CONSUMER, message, channel, m -> {});
        dispatcher.dispatch(CONSUMER, message, channel, m -> {});
        dispatcher.dispatch("otro.consumidor", message, channel, m -> {});

        verify(retry, times(1)).registerMeters(CONSUMER);
        verify(retry, times(1)).registerMeters("otro.consumidor");
    }

    @Test
    void dispatch_deUnConsumidorYaRegistradoAlArrancar_noLoVuelveARegistrar() throws Exception {
        dispatcher.registerConsumer(CONSUMER);

        dispatcher.dispatch(CONSUMER, message, channel, m -> {});

        verify(retry, times(1)).registerMeters(CONSUMER);
    }

    @Test
    void dispatch_siRegistrarSusSeriesFalla_procesaYConfirmaIgualYLoReintentaDespues() throws Exception {
        doThrow(new IllegalStateException("registro roto"))
                .doNothing()
                .when(retry)
                .registerMeters(CONSUMER);

        dispatcher.dispatch(CONSUMER, message, channel, m -> {});
        dispatcher.dispatch(CONSUMER, message, channel, m -> {});

        // va antes del ack: si subiera, el mensaje se quedaría sin ack ni nack ocupando el prefetch
        verify(channel, times(2)).basicAck(TAG, false);
        verify(retry, times(2)).registerMeters(CONSUMER);
    }

    private double sumaDe(String metrica) {
        return meters.find(metrica).counters().stream()
                .mapToDouble(Counter::count)
                .sum();
    }

    private double desenlaces(String result) {
        Counter contador = meters.find(IdempotentHandler.METRIC_PROCESSED)
                .tags("consumer", CONSUMER, "result", result)
                .counter();
        return contador != null ? contador.count() : 0;
    }

    private static Message conTag() {
        MessageProperties props = new MessageProperties();
        props.setDeliveryTag(TAG);
        return new Message(new byte[0], props);
    }
}
