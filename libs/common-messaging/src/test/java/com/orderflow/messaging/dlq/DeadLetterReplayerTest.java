package com.orderflow.messaging.dlq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.core.ChannelCallback;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.support.RabbitExceptionTranslator;

import com.orderflow.messaging.amqp.ConfirmedPublisher;
import com.orderflow.messaging.amqp.OriginHeaders;
import com.orderflow.messaging.retry.RetryScheduler;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.GetResponse;

/**
 * Qué lleva la copia del replay y qué pasa con el canal si algo falla a medias. Que el broker la
 * deje en la cola de trabajo, y solo en ella, en {@code DlqAdminIT} de order-service.
 */
class DeadLetterReplayerTest {

    private static final Instant AHORA = Instant.parse("2026-12-18T10:15:30Z");
    private static final String COLA = "q.test.replay";
    private static final String DLQ = OrderflowTopology.deadLetterQueueOf(COLA);

    private final RabbitTemplate rabbit = mock(RabbitTemplate.class);
    private final AmqpAdmin admin = mock(AmqpAdmin.class);
    private final ConfirmedPublisher publisher = mock(ConfirmedPublisher.class);
    private final Channel canal = mock(Channel.class);
    private final DeadLetterReplayer replayer =
            new DeadLetterReplayer(rabbit, admin, publisher, Clock.fixed(AHORA, ZoneOffset.UTC));

    @BeforeEach
    void laDlqExisteYElTemplatePrestaElCanal() throws Exception {
        when(admin.getQueueInfo(DLQ)).thenReturn(new QueueInformation(DLQ, 1, 0));
        when(rabbit.execute(any())).thenAnswer(invocacion -> {
            ChannelCallback<?> callback = invocacion.getArgument(0);
            try {
                return callback.doInRabbit(canal);
            } catch (Exception e) {
                // lo mismo que hace el RabbitTemplate de verdad con lo que lanza el callback
                throw RabbitExceptionTranslator.convertRabbitAccessException(e);
            }
        });
    }

    // ---------- la copia ----------

    @Test
    void copiaParaReplay_conLaCopiaDeLaDlq_quitaElDiagnosticoYElHistorialYEmpiezaLosReintentosDeCero() {
        MessageProperties props = new MessageProperties();
        props.setMessageId("msg-1");
        props.setType("test.replay.v1");
        props.setHeader("traceparent", "00-traza-01");
        props.setHeader(OriginHeaders.HEADER_EXCHANGE, OrderflowTopology.EXCHANGE_EVENTS);
        props.setHeader(OriginHeaders.HEADER_ROUTING_KEY, "test.replay.v1");
        props.setHeader(RetryScheduler.HEADER_RETRY_COUNT, 4);
        DeadLetterPublisher.DIAGNOSTIC_HEADERS.forEach(header -> props.setHeader(header, "diagnóstico viejo"));
        DeadLetterPublisher.BROKER_HISTORY_HEADERS.forEach(header -> props.setHeader(header, "historial"));
        props.setRetryCount(3);
        Message muerto = new Message("{\"n\":1}".getBytes(StandardCharsets.UTF_8), props);

        Message copia = DeadLetterReplayer.copiaParaReplay(muerto, AHORA);

        MessageProperties enviada = copia.getMessageProperties();
        assertThat(enviada.getHeaders())
                .containsEntry(RetryScheduler.HEADER_RETRY_COUNT, 0)
                .containsEntry(DeadLetterReplayer.HEADER_REPLAYED_AT, "2026-12-18T10:15:30Z")
                .containsEntry("traceparent", "00-traza-01")
                .containsEntry(OriginHeaders.HEADER_EXCHANGE, OrderflowTopology.EXCHANGE_EVENTS)
                .containsEntry(OriginHeaders.HEADER_ROUTING_KEY, "test.replay.v1")
                .doesNotContainKeys(DeadLetterPublisher.DIAGNOSTIC_HEADERS.toArray(String[]::new))
                .doesNotContainKeys(DeadLetterPublisher.BROKER_HISTORY_HEADERS.toArray(String[]::new));
        assertThat(enviada.getMessageId()).isEqualTo("msg-1");
        assertThat(enviada.getType()).isEqualTo("test.replay.v1");
        assertThat(enviada.getDeliveryMode()).isEqualTo(MessageDeliveryMode.PERSISTENT);
        // Spring lo publicaría como header retry-count y contradiría a x-retry-count
        assertThat(enviada.getRetryCount()).isZero();
        assertThat(copia.getBody()).isEqualTo(muerto.getBody());
        // la copia es otra: tocarla no cambia lo que se devuelve a la DLQ si la publicación falla
        assertThat(props.getHeaders()).containsEntry(RetryScheduler.HEADER_RETRY_COUNT, 4);
    }

    // ---------- el bucle ----------

    @Test
    void replay_conLaCopiaConfirmada_laPublicaEnLaVueltaDeSuColaYConfirmaElOriginal() throws Exception {
        when(canal.basicGet(DLQ, false)).thenReturn(sacado(7, "msg-1"), (GetResponse) null);
        when(publisher.publish(anyString(), anyString(), any(Message.class))).thenReturn(true);

        ReplayResult resultado = replayer.replay(DLQ, 5);

        assertThat(resultado).isEqualTo(new ReplayResult(DLQ, COLA, List.of("msg-1"), false));
        verify(publisher).publish(eq(OrderflowTopology.EXCHANGE_RETRY_RETURN), eq(COLA), any(Message.class));
        verify(canal).basicAck(7, false);
    }

    @Test
    void replay_siElBrokerNoAceptaLaCopia_devuelveElMensajeALaDlqYSePara() throws Exception {
        when(canal.basicGet(DLQ, false)).thenReturn(sacado(7, "msg-1"), sacado(8, "msg-2"));
        when(publisher.publish(anyString(), anyString(), any(Message.class))).thenReturn(true, false);

        ReplayResult resultado = replayer.replay(DLQ, 5);

        assertThat(resultado).isEqualTo(new ReplayResult(DLQ, COLA, List.of("msg-1"), true));
        verify(canal).basicAck(7, false);
        verify(canal).basicNack(8, false, true);
        verify(canal, never()).basicAck(eq(8L), anyBoolean());
    }

    @Test
    void replay_siFallaUnAckAMedias_abortaElCanalYDiceQueSeRepublicoAntes() throws Exception {
        when(canal.basicGet(DLQ, false)).thenReturn(sacado(7, "msg-1"), sacado(8, "msg-2"));
        when(publisher.publish(anyString(), anyString(), any(Message.class))).thenReturn(true);
        doThrow(new IOException("canal caído")).when(canal).basicAck(8, false);

        ReplayResult resultado = replayer.replay(DLQ, 5);

        // msg-1 salió de verdad: con un 500 a secas, el operador lo reprocesaría otra vez
        assertThat(resultado).isEqualTo(new ReplayResult(DLQ, COLA, List.of("msg-1"), true));
        // de vuelta en la caché de Spring, msg-2 seguiría sin ack en un canal que nadie mira
        verify(canal).abort();
    }

    @Test
    void replay_conUnaDlqQueNoExiste_lanzaSinTocarElBroker() throws Exception {
        when(admin.getQueueInfo(DLQ)).thenReturn(null);

        assertThatThrownBy(() -> replayer.replay(DLQ, 1)).isInstanceOf(DeadLetterQueueNotFoundException.class);

        verify(canal, never()).basicGet(anyString(), anyBoolean());
    }

    // ---------- apoyo ----------

    private static GetResponse sacado(long deliveryTag, String messageId) {
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                .messageId(messageId)
                .type("test.replay.v1")
                .headers(Map.of(DeadLetterPublisher.HEADER_REASON, "permanent"))
                .build();
        return new GetResponse(
                new Envelope(deliveryTag, false, OrderflowTopology.EXCHANGE_DLX, DLQ),
                props,
                "{}".getBytes(StandardCharsets.UTF_8),
                0);
    }
}
