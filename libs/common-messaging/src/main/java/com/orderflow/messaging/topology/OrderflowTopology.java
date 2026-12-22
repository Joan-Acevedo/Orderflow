package com.orderflow.messaging.topology;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;

/**
 * Topología AMQP de OrderFlow (docs/PLAN.md §2.5), declarada en código y NUNCA a mano en la
 * UI de management: el broker se puede borrar entero y el sistema se reconstruye al arrancar.
 *
 * <p>La declara cualquier servicio que arranque —es idempotente en RabbitMQ— para que el orden
 * de arranque no importe: un consumidor no puede perder mensajes porque su cola aún no exista.
 *
 * <p>Los argumentos de una cola durable son inmutables en RabbitMQ: redeclararla con otros da
 * PRECONDITION_FAILED. Por eso las colas de trabajo nacieron con los de dead-letter, y por eso el
 * nombre de un escalón de retry incluye su TTL: cambiarlo en la configuración crea una cola nueva
 * en lugar de chocar con la anterior, que se vacía sola porque su TTL sigue corriendo.
 */
public final class OrderflowTopology {

    /** Todo el tráfico de negocio. El `type` del CloudEvent es la routing key. */
    public static final String EXCHANGE_EVENTS = "orderflow.events";

    /** Dead letter exchange: recibe lo que un consumidor rechaza o lo que agota los reintentos. */
    public static final String EXCHANGE_DLX = "orderflow.dlx";

    /** Entrada a los escalones. La routing key es el nombre de la cola del escalón. */
    public static final String EXCHANGE_RETRY = "orderflow.retry";

    /** Salida de los escalones al vencer el TTL. La routing key es la cola de trabajo. */
    public static final String EXCHANGE_RETRY_RETURN = "orderflow.retry-return";

    public static final String QUEUE_INVENTORY_ORDER_CREATED = "q.inventory.order-created";
    public static final String QUEUE_PAYMENT_INVENTORY_RESERVED = "q.payment.inventory-reserved";
    public static final String QUEUE_ORDER_SAGA = "q.order.saga";
    public static final String QUEUE_NOTIFICATION_ORDER = "q.notification.order";

    /** Cada cola de trabajo tiene su DLQ, sin consumidor: se acumula y se ve en métricas. */
    public static final String DLQ_SUFFIX = ".dlq";

    private static final String RETRY_INFIX = ".retry.";

    private OrderflowTopology() {}

    /** Nombre de la DLQ de una cola de trabajo, que es también su routing key en el DLX. */
    public static String deadLetterQueueOf(String workQueue) {
        return workQueue + DLQ_SUFFIX;
    }

    /**
     * La cola de trabajo de una DLQ: el camino inverso de {@link #deadLetterQueueOf}. El replay
     * devuelve ahí lo que saca de la DLQ (ADR-013).
     *
     * @throws IllegalArgumentException si el nombre no es el de una DLQ: tratar una cola de trabajo
     *     como DLQ la vaciaría en sí misma
     */
    public static String workQueueOf(String deadLetterQueue) {
        if (deadLetterQueue == null
                || !deadLetterQueue.endsWith(DLQ_SUFFIX)
                || deadLetterQueue.length() == DLQ_SUFFIX.length()) {
            throw new IllegalArgumentException(
                    "'%s' no es una DLQ: su nombre tiene que acabar en %s".formatted(deadLetterQueue, DLQ_SUFFIX));
        }
        return deadLetterQueue.substring(0, deadLetterQueue.length() - DLQ_SUFFIX.length());
    }

    /** Cola en la que un mensaje de {@code workQueue} espera {@code ttl} antes de volver a ella. */
    public static String retryQueueOf(String workQueue, Duration ttl) {
        return workQueue + RETRY_INFIX + tierName(ttl);
    }

    /** {@code 5s}, {@code 2m}, {@code 100ms}: la unidad más grande que no pierde precisión. */
    public static String tierName(Duration ttl) {
        long millis = ttl.toMillis();
        if (millis % 60_000 == 0) {
            return millis / 60_000 + "m";
        }
        return millis % 1_000 == 0 ? millis / 1_000 + "s" : millis + "ms";
    }

    public static Declarables declarables(List<Duration> retryTiers) {
        List<Declarable> all = new ArrayList<>();
        all.add(new TopicExchange(EXCHANGE_EVENTS, true, false));
        all.add(new DirectExchange(EXCHANGE_DLX, true, false));
        all.add(new DirectExchange(EXCHANGE_RETRY, true, false));
        all.add(new DirectExchange(EXCHANGE_RETRY_RETURN, true, false));

        // Los bindings son la causa #1 de "el mensaje no llega": una routing key sin binding
        // se descarta en silencio. Por eso viven aquí, versionados y con test.
        // reserva con order.created y devuelve el stock con payment.failed (3.6) o con el
        // timeout de la saga (3.7, ADR-016)
        all.addAll(workQueue(
                QUEUE_INVENTORY_ORDER_CREATED,
                retryTiers,
                "order.created.v1",
                "payment.failed.v1",
                "order.timed_out.v1"));
        // cobra con inventory.reserved y, con el timeout de la saga, reembolsa o deja una lápida
        // (3.7b, ADR-017)
        all.addAll(
                workQueue(QUEUE_PAYMENT_INVENTORY_RESERVED, retryTiers, "inventory.reserved.v1", "order.timed_out.v1"));
        // order-service consume de vuelta todo para agregar el estado de la saga
        all.addAll(workQueue(QUEUE_ORDER_SAGA, retryTiers, "inventory.#", "payment.#"));
        // fan-out: añadir consumidores no obliga a tocar a ningún productor
        all.addAll(workQueue(QUEUE_NOTIFICATION_ORDER, retryTiers, "order.#"));

        return new Declarables(all);
    }

    /**
     * Cola de trabajo durable, su DLQ, sus escalones de retry y los bindings de todas.
     *
     * <p>Un escalón es una cola y no un TTL por mensaje en una cola única: RabbitMQ solo expira lo
     * que llega a la cabeza, así que un mensaje de diez minutos retendría a todos los de detrás.
     */
    public static List<Declarable> workQueue(String name, List<Duration> retryTiers, String... routingKeys) {
        String dlq = deadLetterQueueOf(name);
        Queue work = QueueBuilder.durable(name)
                .withArguments(Map.of("x-dead-letter-exchange", EXCHANGE_DLX, "x-dead-letter-routing-key", dlq))
                .build();

        List<Declarable> declarables = new ArrayList<>();
        declarables.add(work);
        declarables.add(QueueBuilder.durable(dlq).build());
        declarables.add(new Binding(dlq, Binding.DestinationType.QUEUE, EXCHANGE_DLX, dlq, null));
        for (String routingKey : routingKeys) {
            declarables.add(BindingBuilder.bind(work)
                    .to(new TopicExchange(EXCHANGE_EVENTS, true, false))
                    .with(routingKey));
        }
        // La vuelta no pasa por orderflow.events: ahí la recibirían también las demás colas
        // enlazadas al mismo evento, que ya lo procesaron.
        declarables.add(new Binding(name, Binding.DestinationType.QUEUE, EXCHANGE_RETRY_RETURN, name, null));
        for (Duration ttl : retryTiers) {
            String escalon = retryQueueOf(name, ttl);
            declarables.add(QueueBuilder.durable(escalon)
                    .ttl(Math.toIntExact(ttl.toMillis()))
                    .deadLetterExchange(EXCHANGE_RETRY_RETURN)
                    .deadLetterRoutingKey(name)
                    .build());
            declarables.add(new Binding(escalon, Binding.DestinationType.QUEUE, EXCHANGE_RETRY, escalon, null));
        }
        return declarables;
    }
}
