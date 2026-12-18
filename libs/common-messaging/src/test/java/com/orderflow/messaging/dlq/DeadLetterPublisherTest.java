package com.orderflow.messaging.dlq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.sql.SQLTransientConnectionException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;

import com.orderflow.messaging.amqp.ConfirmedPublisher;
import com.orderflow.messaging.amqp.OriginHeaders;
import com.orderflow.messaging.listener.PermanentProcessingException;
import com.orderflow.messaging.retry.RetryScheduler;
import com.orderflow.messaging.topology.OrderflowTopology;

/**
 * Qué lleva la copia que va a la DLQ. Que el broker la acepte y llegue entera, en {@link
 * DeadLetterIT}.
 */
class DeadLetterPublisherTest {

    private static final Instant AHORA = Instant.parse("2026-12-18T10:15:30Z");
    private static final String COLA = "q.test.dlq";
    private static final String TIPO = "test.dlq.v1";

    private final ConfirmedPublisher publisher = mock(ConfirmedPublisher.class);
    private final DeadLetterPublisher deadLetters =
            new DeadLetterPublisher(publisher, Clock.fixed(AHORA, ZoneOffset.UTC));

    @BeforeEach
    void elBrokerAceptaLaCopia() {
        when(publisher.publish(anyString(), anyString(), any(Message.class))).thenReturn(true);
    }

    // ---------- tests ----------

    @Test
    void publish_conUnFalloPermanente_vaAlDlxPorLaRoutingKeyDeSuDlqConElDiagnostico() {
        Message original = recibidoDelExchangeDeNegocio(Map.of("traceparent", "00-traza-01"));

        boolean aSalvo = deadLetters.publish(
                original, DeadLetterReason.PERMANENT, new IllegalArgumentException("sin message_id"));

        assertThat(aSalvo).isTrue();
        MessageProperties copia = copiaPublicada().getMessageProperties();
        assertThat(copia.getHeaders())
                .containsEntry(DeadLetterPublisher.HEADER_REASON, "permanent")
                .containsEntry(DeadLetterPublisher.HEADER_EXCEPTION_CLASS, "java.lang.IllegalArgumentException")
                .containsEntry(DeadLetterPublisher.HEADER_EXCEPTION_MESSAGE, "sin message_id")
                .containsEntry(DeadLetterPublisher.HEADER_FAILED_AT, "2026-12-18T10:15:30Z")
                .containsEntry(RetryScheduler.HEADER_RETRY_COUNT, 0)
                .containsEntry(OriginHeaders.HEADER_EXCHANGE, OrderflowTopology.EXCHANGE_EVENTS)
                .containsEntry(OriginHeaders.HEADER_ROUTING_KEY, TIPO)
                .containsEntry("traceparent", "00-traza-01");
        assertThat(copia.getMessageId()).isEqualTo("msg-1");
        assertThat(copia.getType()).isEqualTo(TIPO);
        // Spring vacía el modo al recibir: sin volver a ponerlo, reiniciar el broker vaciaría la DLQ
        assertThat(copia.getDeliveryMode()).isEqualTo(MessageDeliveryMode.PERSISTENT);
    }

    @Test
    void publish_conUnaCadenaDeCausas_nombraLaCausaRaizYGuardaLaTrazaDesdeLaDeFuera() {
        RuntimeException error =
                new IllegalStateException("envoltorio", new SQLTransientConnectionException("la base no responde"));

        deadLetters.publish(recibidoDelExchangeDeNegocio(Map.of()), DeadLetterReason.RETRIES_EXHAUSTED, error);

        Map<String, Object> headers = copiaPublicada().getMessageProperties().getHeaders();
        assertThat(headers)
                .containsEntry(DeadLetterPublisher.HEADER_REASON, "retries-exhausted")
                .containsEntry(DeadLetterPublisher.HEADER_EXCEPTION_CLASS, "java.sql.SQLTransientConnectionException")
                .containsEntry(DeadLetterPublisher.HEADER_EXCEPTION_MESSAGE, "la base no responde");
        // La traza empieza por la de fuera. El "Caused by" casi nunca cabe en 4 KB: los frames de
        // la excepción de fuera (aquí los de JUnit, en producción los del contenedor de Spring)
        // llenan el tope antes. Por eso la causa raíz tiene sus propios headers (ADR-012).
        assertThat((String) headers.get(DeadLetterPublisher.HEADER_STACKTRACE))
                .startsWith("java.lang.IllegalStateException: envoltorio")
                .contains("\tat " + DeadLetterPublisherTest.class.getName());
    }

    @Test
    void publish_conUnaCadenaDeCausasConCiclo_terminaYNombraLaUltimaSinRepetir() {
        IllegalStateException fuera = new IllegalStateException("fuera");
        UnsupportedOperationException dentro = new UnsupportedOperationException("dentro");
        fuera.initCause(dentro);
        dentro.initCause(fuera);

        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> deadLetters.publish(recibidoDelExchangeDeNegocio(Map.of()), DeadLetterReason.PERMANENT, fuera));

        assertThat(copiaPublicada().getMessageProperties().getHeaders())
                .containsEntry(DeadLetterPublisher.HEADER_EXCEPTION_CLASS, "java.lang.UnsupportedOperationException");
    }

    @Test
    void publish_conUnaExcepcionSinMensaje_dejaElHeaderVacioEnVezDeOmitirlo() {
        deadLetters.publish(
                recibidoDelExchangeDeNegocio(Map.of()), DeadLetterReason.PERMANENT, new NullPointerException());

        // todas las copias llevan los mismos headers: quien las lea no tiene que distinguir casos
        assertThat(copiaPublicada().getMessageProperties().getHeaders())
                .containsEntry(DeadLetterPublisher.HEADER_EXCEPTION_MESSAGE, "");
    }

    @Test
    void publish_conUnMensajeDeErrorEnorme_cortaMensajeYTrazaA4Kb() {
        String enorme = "a" + "ñ".repeat(5_000);

        deadLetters.publish(
                recibidoDelExchangeDeNegocio(Map.of()),
                DeadLetterReason.PERMANENT,
                new PermanentProcessingException(enorme));

        Map<String, Object> headers = copiaPublicada().getMessageProperties().getHeaders();
        String mensaje = (String) headers.get(DeadLetterPublisher.HEADER_EXCEPTION_MESSAGE);
        String traza = (String) headers.get(DeadLetterPublisher.HEADER_STACKTRACE);
        assertThat(utf8(mensaje)).hasSizeLessThanOrEqualTo(DeadLetterPublisher.MAX_HEADER_BYTES);
        assertThat(utf8(traza)).hasSizeLessThanOrEqualTo(DeadLetterPublisher.MAX_HEADER_BYTES);
        assertThat(mensaje).startsWith("aññ").endsWith(DeadLetterPublisher.TRUNCATION_MARK);
        assertThat(traza).startsWith(PermanentProcessingException.class.getName() + ": aññ");
    }

    @Test
    void truncar_siElCorteCaeEnMitadDeUnCaracter_retrocedeHastaElCaracterEntero() {
        // la "a" deja cada "ñ" (dos bytes) empezando en offset impar, y el corte en uno par: cae
        // justo en el segundo byte de una "ñ". Un corte por bytes a ciegas dejaría media al final
        String texto = "a" + "ñ".repeat(5_000);
        int corte = DeadLetterPublisher.MAX_HEADER_BYTES - utf8(DeadLetterPublisher.TRUNCATION_MARK).length;
        assertThat(utf8(texto)[corte] & 0xC0)
                .as("el corte cae en un byte de continuación")
                .isEqualTo(0x80);

        String cortado = DeadLetterPublisher.truncar(texto);

        assertThat(utf8(cortado)).hasSizeLessThanOrEqualTo(DeadLetterPublisher.MAX_HEADER_BYTES);
        assertThat(cortado).doesNotContain("�").endsWith("ñ" + DeadLetterPublisher.TRUNCATION_MARK);
    }

    @Test
    void truncar_conUnTextoQueCabe_loDejaIgual() {
        String texto = "ñ".repeat(100);

        assertThat(DeadLetterPublisher.truncar(texto)).isSameAs(texto);
    }

    @Test
    void publish_deUnMensajeQueVolvioDeUnEscalon_conservaElOrigenQueGraboElRetry() {
        // al volver de un escalón llega por el exchange de retorno, con la cola como routing key:
        // republicar ahí no es "el origen", y el replay de la 3.4 lo necesita
        MessageProperties props = propiedadesRecibidas(OrderflowTopology.EXCHANGE_RETRY_RETURN, COLA);
        props.setHeader(OriginHeaders.HEADER_EXCHANGE, OrderflowTopology.EXCHANGE_EVENTS);
        props.setHeader(OriginHeaders.HEADER_ROUTING_KEY, TIPO);
        props.setHeader(RetryScheduler.HEADER_RETRY_COUNT, 4);

        deadLetters.publish(
                new Message(new byte[0], props), DeadLetterReason.RETRIES_EXHAUSTED, new IllegalStateException());

        assertThat(copiaPublicada().getMessageProperties().getHeaders())
                .containsEntry(OriginHeaders.HEADER_EXCHANGE, OrderflowTopology.EXCHANGE_EVENTS)
                .containsEntry(OriginHeaders.HEADER_ROUTING_KEY, TIPO)
                .containsEntry(RetryScheduler.HEADER_RETRY_COUNT, 4);
    }

    @Test
    void publish_deUnMensajeConHistorialDelBroker_noLoCopia() {
        // RabbitMQ 4 descarta el x-death que publica un cliente; copiar el resto dejaría un
        // x-first-death-queue sin el x-death que lo explica
        Message vuelta = recibidoDelExchangeDeNegocio(Map.of(
                "x-death",
                List.of(Map.of("queue", COLA + ".retry.10m", "reason", "expired")),
                "x-first-death-queue",
                COLA + ".retry.10m",
                "x-first-death-reason",
                "expired",
                "x-first-death-exchange",
                OrderflowTopology.EXCHANGE_RETRY,
                "x-last-death-queue",
                COLA + ".retry.10m",
                "x-last-death-reason",
                "expired",
                "x-last-death-exchange",
                OrderflowTopology.EXCHANGE_RETRY));
        // Spring AMQP 3.2 lo deriva del count del x-death al recibir, y al publicar lo escribe como
        // header retry-count: la copia diría 1 donde x-retry-count dice 4
        vuelta.getMessageProperties().setRetryCount(1);

        deadLetters.publish(vuelta, DeadLetterReason.RETRIES_EXHAUSTED, new IllegalStateException());

        MessageProperties copia = copiaPublicada().getMessageProperties();
        assertThat(copia.getRetryCount()).isZero();
        assertThat(copia.getHeaders())
                .doesNotContainKeys(
                        "x-death",
                        "x-first-death-queue",
                        "x-first-death-reason",
                        "x-first-death-exchange",
                        "x-last-death-queue",
                        "x-last-death-reason",
                        "x-last-death-exchange");
    }

    @Test
    void publish_siElBrokerNoAceptaLaCopia_loDiceParaQueElOriginalNoSeConfirme() {
        when(publisher.publish(anyString(), anyString(), any(Message.class))).thenReturn(false);

        assertThat(deadLetters.publish(
                        recibidoDelExchangeDeNegocio(Map.of()),
                        DeadLetterReason.PERMANENT,
                        new IllegalStateException()))
                .isFalse();
    }

    // ---------- apoyo ----------

    private static Message recibidoDelExchangeDeNegocio(Map<String, Object> headers) {
        MessageProperties props = propiedadesRecibidas(OrderflowTopology.EXCHANGE_EVENTS, TIPO);
        headers.forEach(props::setHeader);
        return new Message("cuerpo".getBytes(StandardCharsets.UTF_8), props);
    }

    private static MessageProperties propiedadesRecibidas(String exchange, String routingKey) {
        MessageProperties props = new MessageProperties();
        props.setConsumerQueue(COLA);
        props.setReceivedExchange(exchange);
        props.setReceivedRoutingKey(routingKey);
        props.setMessageId("msg-1");
        props.setType(TIPO);
        return props;
    }

    private Message copiaPublicada() {
        ArgumentCaptor<Message> copia = ArgumentCaptor.forClass(Message.class);
        verify(publisher)
                .publish(
                        eq(OrderflowTopology.EXCHANGE_DLX),
                        eq(OrderflowTopology.deadLetterQueueOf(COLA)),
                        copia.capture());
        return copia.getValue();
    }

    private static byte[] utf8(String texto) {
        return texto.getBytes(StandardCharsets.UTF_8);
    }
}
