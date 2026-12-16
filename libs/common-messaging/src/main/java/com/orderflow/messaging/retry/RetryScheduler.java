package com.orderflow.messaging.retry;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.connection.ChannelProxy;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.support.DefaultMessagePropertiesConverter;

import com.orderflow.messaging.topology.OrderflowTopology;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ReturnListener;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Aparta un mensaje que falló por un motivo pasajero para que vuelva a su cola más tarde
 * (RF-07, docs/PLAN.md §5.3).
 *
 * <p>Lo que espera es una <b>copia</b> en la cola del escalón; al vencer el TTL, el broker la
 * devuelve a la cola de trabajo. Quien llama confirma el original solo si este método dice que la
 * copia está a salvo. Entre las dos cosas cabe una caída, y entonces habrá dos copias del mismo
 * {@code message_id}: las absorbe el {@code IdempotentHandler}. El orden contrario perdería el
 * mensaje.
 */
public class RetryScheduler {

    private static final Logger log = LoggerFactory.getLogger(RetryScheduler.class);

    /** Reintentos ya hechos. Lo lleva el mensaje, así que sobrevive a reinicios y vale entre réplicas. */
    public static final String HEADER_RETRY_COUNT = "x-retry-count";

    /** docs/PLAN.md §8.2. Etiquetas: {@code consumer} y {@code tier}. */
    public static final String METRIC_RETRY = "orderflow.messages.retry";

    private static final Duration ESPERA_CONFIRM = Duration.ofSeconds(5);

    private final RabbitTemplate rabbit;
    private final List<Duration> tiers;
    private final MeterRegistry meters;
    private final DefaultMessagePropertiesConverter conversor = new DefaultMessagePropertiesConverter();

    public RetryScheduler(RabbitTemplate rabbit, RetryProperties properties, MeterRegistry meters) {
        this.rabbit = rabbit;
        this.tiers = properties.tiers();
        this.meters = meters;
    }

    /**
     * Deja una copia del mensaje esperando en el escalón que le toca.
     *
     * @return el escalón en el que espera, o vacío si agotó los reintentos o no consta que la copia
     *     esté a salvo; entonces el original no se puede confirmar. Si lo que falló fue la espera
     *     del confirm, la copia puede haber llegado: el mensaje estará en la DLQ y en el escalón.
     */
    public Optional<String> schedule(String consumerName, Message message) {
        int reintentos = retryCountOf(message);
        if (reintentos >= tiers.size()) {
            return Optional.empty();
        }
        Duration ttl = tiers.get(reintentos);
        String cola =
                OrderflowTopology.retryQueueOf(message.getMessageProperties().getConsumerQueue(), ttl);
        if (!publicarConfirmado(cola, copiaPara(message, reintentos + 1))) {
            return Optional.empty();
        }
        String escalon = OrderflowTopology.tierName(ttl);
        Counter.builder(METRIC_RETRY)
                .tag("consumer", consumerName)
                .tag("tier", escalon)
                .register(meters)
                .increment();
        return Optional.of(escalon);
    }

    /** Un header ausente o que no es una cuenta empieza de cero: lo peor que pasa es reintentar de más. */
    static int retryCountOf(Message message) {
        Object valor = message.getMessageProperties().getHeader(HEADER_RETRY_COUNT);
        return valor instanceof Number cuenta ? Math.max(0, cuenta.intValue()) : 0;
    }

    private static Message copiaPara(Message original, int reintento) {
        return MessageBuilder.fromClonedMessage(original)
                .setHeader(HEADER_RETRY_COUNT, reintento)
                // Spring lo vacía al recibir; sin volver a ponerlo, un reinicio del broker borraría
                // lo que esté esperando
                .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
                .build();
    }

    /**
     * Publica y espera a que el broker diga que la copia está <b>en la cola</b>.
     *
     * <p>El confirm solo no basta: si ninguna cola casa con la routing key, el broker descarta el
     * mensaje y lo confirma igual. Con {@code mandatory} lo devuelve antes de confirmar.
     *
     * <p>Se publica por un canal propio y no por el del consumidor: un exchange inexistente cierra
     * el canal, y en el del consumidor eso reentregaría el mensaje en bucle. Se usa el canal real y
     * no el proxy de Spring por lo mismo que en {@code OutboxPublisher}.
     */
    private boolean publicarConfirmado(String cola, Message copia) {
        AMQP.BasicProperties props =
                conversor.fromMessageProperties(copia.getMessageProperties(), StandardCharsets.UTF_8.name());
        try {
            boolean enCola = Boolean.TRUE.equals(rabbit.execute(proxy -> {
                Channel canal = ((ChannelProxy) proxy).getTargetChannel();
                canal.confirmSelect();
                AtomicBoolean devuelto = new AtomicBoolean();
                ReturnListener alDevolver = canal.addReturnListener(devolucion -> devuelto.set(true));
                try {
                    canal.basicPublish(OrderflowTopology.EXCHANGE_RETRY, cola, true, props, copia.getBody());
                    return canal.waitForConfirms(ESPERA_CONFIRM.toMillis()) && !devuelto.get();
                } finally {
                    canal.removeReturnListener(alDevolver);
                }
            }));
            if (!enCola) {
                log.error("El broker no aceptó la copia para {}: la cola no existe o rechazó el mensaje", cola);
            }
            return enCola;
        } catch (RuntimeException e) {
            // no solo AmqpException: Spring no traduce los fallos al abrir el canal
            log.error("No se pudo publicar la copia para {}", cola, e);
            return false;
        }
    }
}
