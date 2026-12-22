package com.orderflow.messaging.listener;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;

import com.orderflow.messaging.dlq.DeadLetterPublisher;
import com.orderflow.messaging.dlq.DeadLetterReason;
import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.retry.RetryScheduler;
import com.rabbitmq.client.Channel;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * El ack manual de todos los listeners de OrderFlow, en un solo sitio (invariante 3).
 *
 * <p>La secuencia importa y es siempre la misma: primero el efecto de negocio con su
 * transacción, y <b>solo si comitea</b> el {@code basicAck}. Al revés —ack y luego trabajar—
 * un proceso que muere en medio pierde el mensaje sin dejar rastro, que es exactamente el
 * fallo que este repo se propone hacer imposible.
 *
 * <p>Si falla, el {@link ErrorClassifier} decide si el fallo mejora esperando (invariante 8,
 * ADR-010). Los consumidores no participan en esa decisión: lanzan y ya está.
 *
 * <ul>
 *   <li>Transitorio con reintentos por gastar: el {@link RetryScheduler} deja una copia esperando
 *       en su escalón y el original se confirma.
 *   <li>Permanente, sin reintentos por gastar, o sin copia de retry a salvo: el {@link
 *       DeadLetterPublisher} deja en la DLQ una copia que dice por qué (ADR-012) y el original se
 *       confirma.
 *   <li>Si tampoco esa copia queda a salvo: {@code basicNack} con {@code requeue=false}, y el
 *       mensaje sale al DLX declarado en los argumentos de la cola, sin diagnóstico pero entero.
 * </ul>
 *
 * <p>Nunca se devuelve a la cola: con una excepción persistente es el bucle infinito clásico de
 * RabbitMQ, y por eso ese {@code false} no es configurable aquí.
 *
 * <p>Existe porque los tres consumidores escribían el mismo bloque try/catch. Uno copiado tres
 * veces es una convención; uno solo, con su test, es un mecanismo.
 */
public class ManualAckDispatcher {

    private static final Logger log = LoggerFactory.getLogger(ManualAckDispatcher.class);

    /** docs/PLAN.md §8.2. Etiquetas: {@code consumer} y {@code kind}. */
    public static final String METRIC_FAILURES = "orderflow.messages.failures";

    public static final String KIND_TRANSIENT = "transient";
    public static final String KIND_PERMANENT = "permanent";

    private final ErrorClassifier classifier;
    private final RetryScheduler retry;
    private final DeadLetterPublisher deadLetters;
    private final MeterRegistry meters;
    /** Los consumidores cuyas series ya están registradas a cero (ver {@link #registerConsumer}). */
    private final Set<String> consumidoresConSeries = ConcurrentHashMap.newKeySet();

    public ManualAckDispatcher(
            ErrorClassifier classifier, RetryScheduler retry, DeadLetterPublisher deadLetters, MeterRegistry meters) {
        this.classifier = classifier;
        this.retry = retry;
        this.deadLetters = deadLetters;
        this.meters = meters;
    }

    /** Lo que hace el consumidor con el mensaje. Puede lanzar: de eso se encarga el dispatcher. */
    @FunctionalInterface
    public interface MessageHandler {
        void handle(Message message);
    }

    /**
     * Ejecuta el manejador y confirma, aparta para después o manda a la DLQ según el resultado.
     *
     * @throws IOException si el propio ack/nack falla contra el broker; en ese caso el mensaje
     *     queda sin confirmar y RabbitMQ lo reentregará al cerrarse el canal — lo absorbe la
     *     idempotencia del consumidor.
     */
    public void dispatch(String consumerName, Message message, Channel channel, MessageHandler handler)
            throws IOException {
        seriesSinRiesgo(consumerName);
        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        // El ack va FUERA del try del manejador: si el canal se cae al confirmar, el efecto ya
        // comiteó y eso no es un fallo del consumidor. La excepción sube y RabbitMQ reentrega.
        switch (ejecutar(message, handler)) {
            case ProcessingOutcome.Ok ok -> channel.basicAck(deliveryTag, false);
            case ProcessingOutcome.Permanent permanente -> {
                contarFallo(consumerName, KIND_PERMANENT);
                aLaDlq(consumerName, message, channel, DeadLetterReason.PERMANENT, permanente.cause());
            }
            case ProcessingOutcome.Transient transitorio -> {
                contarFallo(consumerName, KIND_TRANSIENT);
                reintentarOALaDlq(consumerName, message, channel, transitorio.cause());
            }
        }
    }

    /**
     * Registra a cero todas las series de un consumidor: los cuatro desenlaces, los dos tipos de fallo
     * y un reintento por escalón (ADR-021). Un contador con etiquetas que nace con su primer suceso no
     * tiene un 0 anterior, y Prometheus no lo ve en {@code rate()} ni en {@code increase()}: el primer
     * reintento después de arrancar no saldría en el dashboard.
     *
     * <p>Cada listener la llama al construirse, con su nombre de consumidor. Llamarla otra vez no hace
     * nada, y {@link #dispatch} la llama también con cada mensaje por si un listener la olvida: así
     * solo se pierde el desenlace del primer mensaje, no los de siempre.
     */
    public void registerConsumer(String consumerName) {
        if (consumidoresConSeries.contains(consumerName)) {
            return;
        }
        for (String result : List.of(
                IdempotentHandler.RESULT_OK,
                IdempotentHandler.RESULT_DUPLICATE,
                IdempotentHandler.RESULT_RETRY,
                IdempotentHandler.RESULT_DLQ)) {
            desenlace(consumerName, result);
        }
        for (String kind : List.of(KIND_TRANSIENT, KIND_PERMANENT)) {
            fallo(consumerName, kind);
        }
        retry.registerMeters(consumerName);
        // Al final: si algo de arriba lanza, la próxima llamada lo vuelve a intentar
        consumidoresConSeries.add(consumerName);
    }

    /**
     * Va antes del ack, así que no puede lanzar: con ack manual, el mensaje se quedaría sin ack ni
     * nack ocupando un hueco del prefetch. Sin sus series a cero el mensaje se procesa igual.
     */
    private void seriesSinRiesgo(String consumerName) {
        try {
            registerConsumer(consumerName);
        } catch (RuntimeException e) {
            log.warn("consumer={}: no se pudieron registrar sus métricas a cero", consumerName, e);
        }
    }

    private ProcessingOutcome ejecutar(Message message, MessageHandler handler) {
        try {
            handler.handle(message);
            return new ProcessingOutcome.Ok();
        } catch (RuntimeException e) {
            return classifier.classify(e);
        }
    }

    private void reintentarOALaDlq(String consumerName, Message message, Channel channel, RuntimeException causa)
            throws IOException {
        if (retry.exhausted(message)) {
            aLaDlq(consumerName, message, channel, DeadLetterReason.RETRIES_EXHAUSTED, causa);
            return;
        }
        Optional<String> escalon = retry.schedule(consumerName, message);
        if (escalon.isEmpty()) {
            aLaDlq(consumerName, message, channel, DeadLetterReason.RETRY_UNAVAILABLE, causa);
            return;
        }
        contarDesenlace(consumerName, IdempotentHandler.RESULT_RETRY);
        log.warn(
                "consumer={} falló procesando type={} message_id={} kind={}; se reintenta en {}",
                consumerName,
                message.getMessageProperties().getType(),
                message.getMessageProperties().getMessageId(),
                KIND_TRANSIENT,
                escalon.get(),
                causa);
        channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
    }

    /**
     * Se cuenta antes de mover el mensaje: quien lo vea en la DLQ ya puede ver también su fallo en
     * la métrica. Lo que mide son intentos fallidos, no mensajes.
     */
    private void contarFallo(String consumerName, String kind) {
        fallo(consumerName, kind).increment();
    }

    /**
     * El desenlace de un mensaje que falló, en {@code orderflow.messages.processed} (docs/PLAN.md §8.2).
     * {@code ok} y {@code duplicate} los cuenta el {@link IdempotentHandler}; estos dos, que solo se
     * deciden aquí, completan la cuenta.
     */
    private void contarDesenlace(String consumerName, String result) {
        desenlace(consumerName, result).increment();
    }

    private Counter fallo(String consumerName, String kind) {
        return Counter.builder(METRIC_FAILURES)
                .tag("consumer", consumerName)
                .tag("kind", kind)
                .register(meters);
    }

    private Counter desenlace(String consumerName, String result) {
        return Counter.builder(IdempotentHandler.METRIC_PROCESSED)
                .tag("consumer", consumerName)
                .tag("result", result)
                .register(meters);
    }

    /**
     * Se cuenta como {@code dlq} tanto si queda la copia con diagnóstico como si el mensaje sale por
     * el DLX de la cola: en los dos casos acaba en la DLQ.
     */
    private void aLaDlq(
            String consumerName, Message message, Channel channel, DeadLetterReason reason, RuntimeException causa)
            throws IOException {
        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        contarDesenlace(consumerName, IdempotentHandler.RESULT_DLQ);
        log.error(
                "consumer={} falló procesando type={} message_id={} reason={}; va a la DLQ",
                consumerName,
                message.getMessageProperties().getType(),
                message.getMessageProperties().getMessageId(),
                reason.headerValue(),
                causa);
        if (copiaEnLaDlq(message, reason, causa)) {
            channel.basicAck(deliveryTag, false);
            return;
        }
        // sin copia a salvo, confirmar lo borraría: el DLX de la cola lo lleva igual, sin diagnóstico
        log.error(
                "consumer={} message_id={}: no quedó copia con diagnóstico en la DLQ; se rechaza para el DLX de la cola",
                consumerName,
                message.getMessageProperties().getMessageId());
        channel.basicNack(deliveryTag, false, false);
    }

    /**
     * Ninguna excepción de aquí puede subir: con ack manual, el mensaje se quedaría sin ack ni nack
     * ocupando un hueco del prefetch hasta que se cerrara el canal. Una excepción con un {@code
     * toString} roto basta para provocarlo al montar la traza.
     */
    private boolean copiaEnLaDlq(Message message, DeadLetterReason reason, RuntimeException causa) {
        try {
            return deadLetters.publish(message, reason, causa);
        } catch (RuntimeException e) {
            log.error(
                    "No se pudo preparar la copia de message_id={} para la DLQ",
                    message.getMessageProperties().getMessageId(),
                    e);
            return false;
        }
    }
}
