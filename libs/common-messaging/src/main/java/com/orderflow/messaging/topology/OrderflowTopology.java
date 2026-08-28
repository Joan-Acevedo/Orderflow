package com.orderflow.messaging.topology;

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
 * <p>Alcance de la tarea 1.7: exchange de negocio, DLX, colas de trabajo con sus bindings y una
 * DLQ por cola. Los ESCALONES de retry (tarea 3.2) son colas nuevas que no alteran estas. Los
 * argumentos de dead-letter sí van desde ya: los argumentos de una cola durable son inmutables
 * en RabbitMQ (redeclarar con otros da PRECONDITION_FAILED), así que añadirlos después obligaría
 * a borrar y recrear las colas de trabajo en un sistema ya en marcha.
 */
public final class OrderflowTopology {

    /** Todo el tráfico de negocio. El `type` del CloudEvent es la routing key. */
    public static final String EXCHANGE_EVENTS = "orderflow.events";

    /** Dead letter exchange: recibe lo que un consumidor rechaza o lo que agota los reintentos. */
    public static final String EXCHANGE_DLX = "orderflow.dlx";

    public static final String QUEUE_INVENTORY_ORDER_CREATED = "q.inventory.order-created";
    public static final String QUEUE_PAYMENT_INVENTORY_RESERVED = "q.payment.inventory-reserved";
    public static final String QUEUE_ORDER_SAGA = "q.order.saga";
    public static final String QUEUE_NOTIFICATION_ORDER = "q.notification.order";

    /** Cada cola de trabajo tiene su DLQ, sin consumidor: se acumula y se ve en métricas. */
    public static final String DLQ_SUFFIX = ".dlq";

    private OrderflowTopology() {}

    /** Nombre de la DLQ de una cola de trabajo, que es también su routing key en el DLX. */
    public static String deadLetterQueueOf(String workQueue) {
        return workQueue + DLQ_SUFFIX;
    }

    public static Declarables declarables() {
        List<Declarable> all = new ArrayList<>();
        all.add(new TopicExchange(EXCHANGE_EVENTS, true, false));
        all.add(new DirectExchange(EXCHANGE_DLX, true, false));

        // Los bindings son la causa #1 de "el mensaje no llega": una routing key sin binding
        // se descarta en silencio. Por eso viven aquí, versionados y con test.
        all.addAll(workQueue(QUEUE_INVENTORY_ORDER_CREATED, "order.created.v1", "payment.failed.v1"));
        all.addAll(workQueue(QUEUE_PAYMENT_INVENTORY_RESERVED, "inventory.reserved.v1"));
        // order-service consume de vuelta todo para agregar el estado de la saga
        all.addAll(workQueue(QUEUE_ORDER_SAGA, "inventory.#", "payment.#"));
        // fan-out: añadir consumidores no obliga a tocar a ningún productor
        all.addAll(workQueue(QUEUE_NOTIFICATION_ORDER, "order.#"));

        return new Declarables(all);
    }

    /** Cola de trabajo durable + su DLQ + los bindings de ambas. */
    private static List<Declarable> workQueue(String name, String... routingKeys) {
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
        return declarables;
    }
}
