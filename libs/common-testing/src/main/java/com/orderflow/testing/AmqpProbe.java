package com.orderflow.testing;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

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
        Instant limite = Instant.now().plus(timeout);
        List<String> vistos = new ArrayList<>();
        while (Instant.now().isBefore(limite)) {
            Message mensaje = rabbit.receive(queue, 500);
            if (mensaje == null) {
                continue;
            }
            String cuerpo = new String(mensaje.getBody(), StandardCharsets.UTF_8);
            if (cuerpo.contains(fragmento)) {
                return mensaje;
            }
            vistos.add(mensaje.getMessageProperties().getMessageId());
        }
        // el detalle importa cuando falla: "no llegó" y "llegaron otros" son bugs distintos
        throw new AssertionError("No llegó a '%s' ningún mensaje con '%s' en %s. Otros mensajes vistos: %s"
                .formatted(queue, fragmento, timeout, vistos));
    }
}
