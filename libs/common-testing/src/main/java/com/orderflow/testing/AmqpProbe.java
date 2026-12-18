package com.orderflow.testing;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

/**
 * Lecturas sobre colas reales para los tests de integración.
 *
 * <p>Una cola compartida entre tests no contiene solo lo tuyo: cuando el publicador del outbox
 * arranca drena TODO lo pendiente, incluido lo que dejaron otras clases de la suite. Por eso
 * aquí no se lee "el primer mensaje" sino el que corresponde al agregado bajo prueba.
 */
public final class AmqpProbe {

    private final RabbitTemplate rabbit;
    private final RabbitAdmin admin;

    public AmqpProbe(RabbitTemplate rabbit) {
        this.rabbit = rabbit;
        this.admin = new RabbitAdmin(rabbit.getConnectionFactory());
    }

    public void purge(String queue) {
        admin.purgeQueue(queue);
    }

    /**
     * Consume de la cola hasta encontrar un mensaje cuyo cuerpo contenga {@code fragmento}.
     * Los mensajes ajenos que se crucen se descartan: ninguna otra prueba lee estas colas.
     */
    public Message awaitMessageContaining(String queue, String fragmento, Duration timeout) {
        return awaitMessage(
                queue,
                "con '" + fragmento + "'",
                mensaje -> new String(mensaje.getBody(), StandardCharsets.UTF_8).contains(fragmento),
                timeout);
    }

    /**
     * Espera la copia en la DLQ y comprueba que llegó <b>al primer intento</b>, por el motivo
     * esperado ({@code permanent}, {@code retry-unavailable}…) y con su diagnóstico (ADR-012).
     *
     * <p>"Al primer intento" es {@code x-retry-count=0}. Lo escribe el código y no el broker, pero
     * {@code RetryTierIT} lo contrasta entrega a entrega con {@code x-last-death-queue}, que sí lo
     * escribe el broker. El historial del broker no sirve aquí: RabbitMQ 4 descarta el {@code
     * x-death} que publica un cliente, así que la copia nunca lo trae.
     *
     * <p>No se mira una métrica: las clases de test dejan vivos sus contextos de Spring y varios
     * consumen de la misma cola, así que el mensaje puede procesarlo otro contexto y el contador
     * subiría allí. Los headers, en cambio, viajan con el mensaje.
     */
    public Message awaitDeadLetteredAtFirstAttempt(String dlq, String messageId, String reason, Duration timeout) {
        Message muerto = awaitMessage(
                dlq,
                "con message_id " + messageId,
                mensaje -> messageId.equals(mensaje.getMessageProperties().getMessageId()),
                timeout);
        assertThat(muerto.getMessageProperties().getHeaders())
                .as("diagnóstico de %s en la DLQ", messageId)
                .containsEntry("x-death-reason", reason)
                .containsEntry("x-retry-count", 0)
                .containsKeys("x-exception-class", "x-stacktrace", "x-failed-at");
        return muerto;
    }

    private Message awaitMessage(String queue, String descripcion, Predicate<Message> buscado, Duration timeout) {
        Instant limite = Instant.now().plus(timeout);
        List<String> vistos = new ArrayList<>();
        while (Instant.now().isBefore(limite)) {
            Message mensaje = rabbit.receive(queue, 500);
            if (mensaje == null) {
                continue;
            }
            if (buscado.test(mensaje)) {
                return mensaje;
            }
            vistos.add(mensaje.getMessageProperties().getMessageId());
        }
        // el detalle importa cuando falla: "no llegó" y "llegaron otros" son bugs distintos
        throw new AssertionError("No llegó a '%s' ningún mensaje %s en %s. Otros mensajes vistos: %s"
                .formatted(queue, descripcion, timeout, vistos));
    }
}
