package com.orderflow.messaging.amqp;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.connection.ChannelProxy;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.support.DefaultMessagePropertiesConverter;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ReturnListener;

/**
 * Publica un mensaje y dice si el broker lo dejó <b>en una cola</b>. Lo usan los dos sitios que
 * apartan una copia antes de confirmar el original: el escalón de retry y la DLQ (ADR-012).
 *
 * <p>El confirm solo no basta: si ninguna cola casa con la routing key, el broker descarta el
 * mensaje y lo confirma igual. Con {@code mandatory} lo devuelve antes de confirmar.
 *
 * <p>Se publica por un canal propio y no por el del consumidor: un exchange inexistente cierra el
 * canal, y en el del consumidor eso reentregaría el mensaje en bucle. Se usa el canal real y no el
 * proxy de Spring por lo mismo que en {@code OutboxPublisher}: si el proxy se cierra y abre otro,
 * el nuevo responde "todo confirmado" sin haber visto el mensaje.
 */
public class ConfirmedPublisher {

    private static final Logger log = LoggerFactory.getLogger(ConfirmedPublisher.class);

    private static final Duration ESPERA_CONFIRM = Duration.ofSeconds(5);

    private final RabbitTemplate rabbit;
    private final DefaultMessagePropertiesConverter conversor = new DefaultMessagePropertiesConverter();

    public ConfirmedPublisher(RabbitTemplate rabbit) {
        this.rabbit = rabbit;
    }

    /**
     * @return {@code true} solo si el broker confirma el mensaje y no lo devuelve. Nunca lanza: quien
     *     llama decide qué hacer con el original, y una excepción lo dejaría sin ack ni nack.
     */
    public boolean publish(String exchange, String routingKey, Message message) {
        try {
            AMQP.BasicProperties props =
                    conversor.fromMessageProperties(message.getMessageProperties(), StandardCharsets.UTF_8.name());
            boolean enCola = Boolean.TRUE.equals(rabbit.execute(proxy -> {
                Channel canal = ((ChannelProxy) proxy).getTargetChannel();
                canal.confirmSelect();
                AtomicBoolean devuelto = new AtomicBoolean();
                ReturnListener alDevolver = canal.addReturnListener(devolucion -> devuelto.set(true));
                try {
                    canal.basicPublish(exchange, routingKey, true, props, message.getBody());
                    return canal.waitForConfirms(ESPERA_CONFIRM.toMillis()) && !devuelto.get();
                } catch (Exception e) {
                    descartar(canal);
                    throw e;
                } finally {
                    canal.removeReturnListener(alDevolver);
                }
            }));
            if (!enCola) {
                log.error(
                        "El broker no aceptó el mensaje para {} con routing key {}: no hay cola o lo rechazó",
                        exchange,
                        routingKey);
            }
            return enCola;
        } catch (RuntimeException e) {
            // no solo AmqpException: Spring no traduce los fallos al abrir el canal
            log.error("No se pudo publicar el mensaje para {} con routing key {}", exchange, routingKey, e);
            return false;
        }
    }

    /**
     * Cierra el canal para que la caché de Spring no lo vuelva a prestar. Si se agotó la espera, el
     * confirm sigue pendiente: un return o un nack tardío sobre ese canal haría fallar la siguiente
     * publicación aunque su mensaje sí hubiera llegado.
     */
    private static void descartar(Channel canal) {
        try {
            canal.abort();
        } catch (IOException | RuntimeException e) {
            // abort ya ignora los fallos al cerrar; lo que quede no cambia que la copia no consta
            log.debug("No se pudo abortar el canal tras un fallo al publicar", e);
        }
    }
}
