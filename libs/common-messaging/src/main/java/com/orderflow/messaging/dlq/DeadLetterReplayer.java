package com.orderflow.messaging.dlq;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.support.DefaultMessagePropertiesConverter;

import com.orderflow.messaging.amqp.ConfirmedPublisher;
import com.orderflow.messaging.retry.RetryScheduler;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;

/**
 * Devuelve mensajes de una DLQ a su cola de trabajo para que se procesen otra vez (RF-10,
 * ADR-013).
 *
 * <p>Van a la cola que falló y a ninguna otra: se publican en {@code orderflow.retry-return} con
 * la cola como routing key, el mismo camino por el que vuelven los escalones. Republicarlos en
 * {@code orderflow.events} los repartiría a todos los consumidores de ese {@code type}, y uno que no
 * lo hubiera procesado aún lo haría sin que nadie lo pidiera.
 *
 * <p>Por cada mensaje: {@code basicGet} sin ack, copia confirmada en la cola de trabajo y solo
 * entonces {@code basicAck}. Si el broker no acepta la copia, el mensaje vuelve a la DLQ y el
 * replay se para. Entre el confirm y el ack cabe una caída: el mensaje quedaría en la cola de
 * trabajo y en la DLQ, y un segundo replay lo absorbe la idempotencia.
 */
public class DeadLetterReplayer {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterReplayer.class);

    /** Cuándo se reprocesó. Si el mensaje vuelve a la DLQ, lo sigue llevando. */
    public static final String HEADER_REPLAYED_AT = "x-replayed-at";

    /** Tope de {@code count}: vaciar una DLQ entera de una vez suele ser no haber corregido la causa. */
    public static final int MAX_COUNT = 100;

    private final RabbitTemplate rabbit;
    private final AmqpAdmin admin;
    private final ConfirmedPublisher publisher;
    private final Clock clock;
    private final DefaultMessagePropertiesConverter conversor = new DefaultMessagePropertiesConverter();

    public DeadLetterReplayer(RabbitTemplate rabbit, AmqpAdmin admin, ConfirmedPublisher publisher, Clock clock) {
        this.rabbit = rabbit;
        this.admin = admin;
        this.publisher = publisher;
        this.clock = clock;
    }

    /**
     * Devuelve hasta {@code count} mensajes de la cabeza de la DLQ a su cola de trabajo.
     *
     * @throws IllegalArgumentException si {@code queue} no es una DLQ o {@code count} se sale de
     *     1..{@value #MAX_COUNT}
     * @throws DeadLetterQueueNotFoundException si la DLQ no existe
     */
    public ReplayResult replay(String queue, int count) {
        String colaDeTrabajo = OrderflowTopology.workQueueOf(queue);
        if (count < 1 || count > MAX_COUNT) {
            throw new IllegalArgumentException("count=%d fuera de 1..%d".formatted(count, MAX_COUNT));
        }
        // basicGet sobre una cola que no existe cierra el canal con un 404: mejor saberlo antes
        if (admin.getQueueInfo(queue) == null) {
            throw new DeadLetterQueueNotFoundException(queue);
        }
        List<String> republicados = new ArrayList<>();
        try {
            boolean completo = Boolean.TRUE.equals(rabbit.execute(canal -> {
                try {
                    return republicar(canal, queue, colaDeTrabajo, count, republicados);
                } catch (Throwable e) {
                    // cerrado así, el broker devuelve a la DLQ lo que quedara sin ack; devuelto a
                    // la caché de Spring, ese mensaje seguiría retenido por un canal que nadie mira
                    descartar(canal);
                    throw e;
                }
            }));
            return new ReplayResult(queue, colaDeTrabajo, republicados, !completo);
        } catch (AmqpException e) {
            // Los ya republicados salieron de verdad: quien llama tiene que saberlo para no
            // repetirlos. Si lo que falló fue un ack, ese mensaje está en la cola de trabajo y de
            // vuelta en la DLQ: la idempotencia absorbe el doble.
            log.error("replay de {} interrumpido tras {} mensajes", queue, republicados.size(), e);
            return new ReplayResult(queue, colaDeTrabajo, republicados, true);
        }
    }

    /** @return false si se paró porque el broker no aceptó una copia */
    private boolean republicar(Channel canal, String dlq, String colaDeTrabajo, int count, List<String> republicados)
            throws IOException {
        for (int i = 0; i < count; i++) {
            GetResponse sacado = canal.basicGet(dlq, false);
            if (sacado == null) {
                return true;
            }
            long tag = sacado.getEnvelope().getDeliveryTag();
            Message mensaje = new Message(
                    sacado.getBody(),
                    conversor.toMessageProperties(
                            sacado.getProps(), sacado.getEnvelope(), StandardCharsets.UTF_8.name()));
            String messageId = mensaje.getMessageProperties().getMessageId();
            Message copia = copiaParaReplay(mensaje, clock.instant());
            if (!publisher.publish(OrderflowTopology.EXCHANGE_RETRY_RETURN, colaDeTrabajo, copia)) {
                canal.basicNack(tag, false, true);
                log.error(
                        "replay de {}: message_id={} no quedó en {}; vuelve a la DLQ y el replay se para",
                        dlq,
                        messageId,
                        colaDeTrabajo);
                return false;
            }
            canal.basicAck(tag, false);
            republicados.add(messageId);
            log.info("replay de {}: message_id={} devuelto a {}", dlq, messageId, colaDeTrabajo);
        }
        return true;
    }

    /**
     * El mensaje como si no hubiera fallado nunca, salvo por {@code x-replayed-at}. Conserva {@code
     * message_id}, que es la clave de la idempotencia, y {@code x-original-*}, que ya solo es
     * diagnóstico.
     */
    static Message copiaParaReplay(Message muerto, Instant ahora) {
        MessageBuilder copia = MessageBuilder.fromClonedMessage(muerto);
        // si vuelve a fallar, el DeadLetterPublisher escribe un diagnóstico nuevo; si no, este ya no explica nada
        DeadLetterPublisher.DIAGNOSTIC_HEADERS.forEach(copia::removeHeader);
        DeadLetterPublisher.BROKER_HISTORY_HEADERS.forEach(copia::removeHeader);
        copia.setHeader(RetryScheduler.HEADER_RETRY_COUNT, 0)
                .setHeader(HEADER_REPLAYED_AT, ahora.toString())
                // al recibir llega vacío; sin volver a ponerlo, un reinicio del broker lo borraría
                .setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        Message aPublicar = copia.build();
        // Spring AMQP 3.2 lo deriva del x-death al recibir y lo publicaría como header retry-count
        aPublicar.getMessageProperties().setRetryCount(0);
        return aPublicar;
    }

    private static void descartar(Channel canal) {
        try {
            canal.abort();
        } catch (IOException | RuntimeException e) {
            log.debug("No se pudo abortar el canal del replay tras un fallo", e);
        }
    }
}
