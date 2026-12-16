package com.orderflow.messaging.listener;

import java.io.IOException;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;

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
 *   <li>Transitorio: el {@link RetryScheduler} deja una copia esperando en su escalón y el original
 *       se confirma.
 *   <li>Permanente, sin reintentos por gastar, o sin copia a salvo: {@code basicNack} con
 *       {@code requeue=false}, y el mensaje sale al DLX declarado en los argumentos de la cola.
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
    private final MeterRegistry meters;

    public ManualAckDispatcher(ErrorClassifier classifier, RetryScheduler retry, MeterRegistry meters) {
        this.classifier = classifier;
        this.retry = retry;
        this.meters = meters;
    }

    /** Lo que hace el consumidor con el mensaje. Puede lanzar: de eso se encarga el dispatcher. */
    @FunctionalInterface
    public interface MessageHandler {
        void handle(Message message);
    }

    /**
     * Ejecuta el manejador y confirma, aparta para después o rechaza según el resultado.
     *
     * @throws IOException si el propio ack/nack falla contra el broker; en ese caso el mensaje
     *     queda sin confirmar y RabbitMQ lo reentregará al cerrarse el canal — lo absorbe la
     *     idempotencia del consumidor.
     */
    public void dispatch(String consumerName, Message message, Channel channel, MessageHandler handler)
            throws IOException {
        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        // El ack va FUERA del try del manejador: si el canal se cae al confirmar, el efecto ya
        // comiteó y eso no es un fallo del consumidor. La excepción sube y RabbitMQ reentrega.
        switch (ejecutar(message, handler)) {
            case ProcessingOutcome.Ok ok -> channel.basicAck(deliveryTag, false);
            case ProcessingOutcome.Permanent permanente -> {
                contarFallo(consumerName, KIND_PERMANENT);
                aLaDlq(consumerName, message, channel, KIND_PERMANENT, permanente.cause());
            }
            case ProcessingOutcome.Transient transitorio -> {
                contarFallo(consumerName, KIND_TRANSIENT);
                Optional<String> escalon = retry.schedule(consumerName, message);
                if (escalon.isPresent()) {
                    log.warn(
                            "consumer={} falló procesando type={} message_id={} kind={}; se reintenta en {}",
                            consumerName,
                            message.getMessageProperties().getType(),
                            message.getMessageProperties().getMessageId(),
                            KIND_TRANSIENT,
                            escalon.get(),
                            transitorio.cause());
                    channel.basicAck(deliveryTag, false);
                } else {
                    aLaDlq(consumerName, message, channel, KIND_TRANSIENT, transitorio.cause());
                }
            }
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

    /**
     * Se cuenta antes de mover el mensaje: quien lo vea en la DLQ ya puede ver también su fallo en
     * la métrica. Lo que mide son intentos fallidos, no mensajes.
     */
    private void contarFallo(String consumerName, String kind) {
        Counter.builder(METRIC_FAILURES)
                .tag("consumer", consumerName)
                .tag("kind", kind)
                .register(meters)
                .increment();
    }

    private static void aLaDlq(
            String consumerName, Message message, Channel channel, String kind, RuntimeException causa)
            throws IOException {
        log.error(
                "consumer={} falló procesando type={} message_id={} kind={}; va a la DLQ",
                consumerName,
                message.getMessageProperties().getType(),
                message.getMessageProperties().getMessageId(),
                kind,
                causa);
        channel.basicNack(message.getMessageProperties().getDeliveryTag(), false, false);
    }
}
