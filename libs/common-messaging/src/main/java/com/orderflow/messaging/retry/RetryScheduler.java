package com.orderflow.messaging.retry;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;

import com.orderflow.messaging.amqp.ConfirmedPublisher;
import com.orderflow.messaging.amqp.OriginHeaders;
import com.orderflow.messaging.topology.OrderflowTopology;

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

    /** Reintentos ya hechos. Lo lleva el mensaje, así que sobrevive a reinicios y vale entre réplicas. */
    public static final String HEADER_RETRY_COUNT = "x-retry-count";

    /** docs/PLAN.md §8.2. Etiquetas: {@code consumer} y {@code tier}. */
    public static final String METRIC_RETRY = "orderflow.messages.retry";

    private final ConfirmedPublisher publisher;
    private final List<Duration> tiers;
    private final MeterRegistry meters;

    public RetryScheduler(ConfirmedPublisher publisher, RetryProperties properties, MeterRegistry meters) {
        this.publisher = publisher;
        this.tiers = properties.tiers();
        this.meters = meters;
    }

    /** Si el mensaje ya pasó por todos los escalones: entonces no hay a cuál mandarlo. */
    public boolean exhausted(Message message) {
        return retryCountOf(message) >= tiers.size();
    }

    /**
     * Deja una copia del mensaje esperando en el escalón que le toca.
     *
     * @return el escalón en el que espera, o vacío si agotó los reintentos o no consta que la copia
     *     esté a salvo; entonces el original no se puede confirmar. Si lo que falló fue la espera
     *     del confirm, la copia puede haber llegado: el mensaje estará en la DLQ y en el escalón.
     */
    public Optional<String> schedule(String consumerName, Message message) {
        if (exhausted(message)) {
            return Optional.empty();
        }
        int reintentos = retryCountOf(message);
        Duration ttl = tiers.get(reintentos);
        String cola =
                OrderflowTopology.retryQueueOf(message.getMessageProperties().getConsumerQueue(), ttl);
        if (!publisher.publish(OrderflowTopology.EXCHANGE_RETRY, cola, copiaPara(message, reintentos + 1))) {
            return Optional.empty();
        }
        String escalon = OrderflowTopology.tierName(ttl);
        contador(consumerName, escalon).increment();
        return Optional.of(escalon);
    }

    /**
     * Registra a cero la cuenta de reintentos de cada escalón para este consumidor (ADR-021). Sin un
     * 0 previo, Prometheus no ve en {@code increase()} los reintentos que hacen nacer la serie, y el
     * panel de reintentos se queda vacío justo la primera vez que algo falla.
     */
    public void registerMeters(String consumerName) {
        tiers.forEach(ttl -> contador(consumerName, OrderflowTopology.tierName(ttl)));
    }

    private Counter contador(String consumerName, String escalon) {
        return Counter.builder(METRIC_RETRY)
                .tag("consumer", consumerName)
                .tag("tier", escalon)
                .register(meters);
    }

    /** Un header ausente o que no es una cuenta empieza de cero: lo peor que pasa es reintentar de más. */
    public static int retryCountOf(Message message) {
        Object valor = message.getMessageProperties().getHeader(HEADER_RETRY_COUNT);
        return valor instanceof Number cuenta ? Math.max(0, cuenta.intValue()) : 0;
    }

    private static Message copiaPara(Message original, int reintento) {
        MessageBuilder copia = MessageBuilder.fromClonedMessage(original);
        // al volver llegará por orderflow.retry-return con la cola como routing key: la DLQ y el
        // replay necesitan saber a dónde se publicó de verdad (ADR-012)
        OriginHeaders.stamp(copia, original)
                .setHeader(HEADER_RETRY_COUNT, reintento)
                // Spring lo vacía al recibir; sin volver a ponerlo, un reinicio del broker borraría
                // lo que esté esperando
                .setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        Message aPublicar = copia.build();
        // Spring AMQP 3.2 lo deriva del x-death al recibir y lo publicaría como header retry-count:
        // se quedaría en 1 para siempre y contradiría a x-retry-count, que es la cuenta que vale
        aPublicar.getMessageProperties().setRetryCount(0);
        return aPublicar;
    }
}
