package com.orderflow.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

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
     * Espera el mensaje en la DLQ y comprueba que llegó <b>al primer intento</b>: un solo rechazo,
     * en su cola de trabajo, sin pasar por ninguna otra.
     *
     * <p>Se mira {@code x-death}, que lo escribe el broker, y no una métrica del consumidor. Las
     * clases de test dejan vivos sus contextos de Spring y varios consumen de la misma cola: el
     * mensaje puede procesarlo otro contexto, y el contador subiría allí.
     */
    public void awaitRejectedAtFirstAttempt(String workQueue, String dlq, String messageId, Duration timeout) {
        Message muerto = awaitMessage(
                dlq,
                "con message_id " + messageId,
                mensaje -> messageId.equals(mensaje.getMessageProperties().getMessageId()),
                timeout);
        assertThat(muerto.getMessageProperties().getXDeathHeader())
                .as("recorrido de %s hasta la DLQ", messageId)
                .extracting(paso -> paso.get("queue"), paso -> paso.get("reason"), paso -> paso.get("count"))
                .containsExactly(tuple(workQueue, "rejected", 1L));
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
