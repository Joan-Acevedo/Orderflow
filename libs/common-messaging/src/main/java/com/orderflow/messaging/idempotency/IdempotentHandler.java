package com.orderflow.messaging.idempotency;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.support.TransactionTemplate;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Idempotencia del consumidor (invariante 2, docs/PLAN.md §5.2). Todo listener pasa por aquí.
 *
 * <p>El orden importa y es lo único que hace que esto funcione: la marca en
 * {@code processed_message} y el efecto de negocio ocurren en la <b>misma</b> transacción.
 *
 * <ul>
 *   <li>Si el efecto falla, se revierte también la marca → el reintento vuelve a procesar.
 *   <li>Si el efecto comitea, la marca comitea con él → la reentrega no repite el efecto.
 * </ul>
 *
 * <p>Marcar primero y ejecutar después en transacciones distintas perdería el mensaje ante un
 * fallo; ejecutar primero y marcar después lo duplicaría. Con una sola transacción no hay
 * ventana entre ambos.
 *
 * <p><b>Límite honesto:</b> esto solo vale si el efecto es transaccional en la MISMA base. Un
 * efecto externo (enviar un email) no puede ser atómico con la marca; ese consumidor declara
 * at-least-once y deduplica por clave de negocio —así lo hará {@code notification-service}.
 */
public class IdempotentHandler {

    private static final Logger log = LoggerFactory.getLogger(IdempotentHandler.class);

    /**
     * docs/PLAN.md §8.2. Etiquetas: {@code consumer} y {@code result}. Aquí se cuentan {@code ok} y
     * {@code duplicate}; {@code retry} y {@code dlq} los cuenta el {@code ManualAckDispatcher}, que es
     * quien decide a dónde va un mensaje que falló.
     */
    public static final String METRIC_PROCESSED = "orderflow.messages.processed";

    public static final String RESULT_OK = "ok";
    public static final String RESULT_DUPLICATE = "duplicate";
    public static final String RESULT_RETRY = "retry";
    public static final String RESULT_DLQ = "dlq";

    private final ProcessedMessageStore store;
    private final TransactionTemplate tx;
    private final MeterRegistry meters;

    public IdempotentHandler(ProcessedMessageStore store, TransactionTemplate tx, MeterRegistry meters) {
        this.store = store;
        this.tx = tx;
        this.meters = meters;
    }

    /**
     * Ejecuta {@code effect} exactamente una vez para el par {@code (consumerName, messageId)}.
     *
     * @return {@code true} si el efecto se ejecutó, {@code false} si el mensaje ya estaba
     *     procesado. En ambos casos el llamador debe hacer ack: un duplicado no es un error.
     * @throws RuntimeException la que lance el efecto, con la transacción ya revertida —marca
     *     incluida—, para que el listener pueda reintentar o mandar a la DLQ.
     */
    public boolean handle(String consumerName, String messageId, Runnable effect) {
        if (messageId == null || messageId.isBlank()) {
            // Sin id no hay deduplicación posible. Es un error permanente del productor
            // (el publicador del outbox siempre pone message_id): no mejora reintentándolo.
            throw new IllegalArgumentException("Mensaje sin message_id para el consumidor " + consumerName);
        }
        // VERSIÓN INGENUA, a propósito (rama how-i-broke-it/naive-consumer, nunca se mergea).
        // Comprobar, ejecutar y marcar: cada paso es razonable por separado, pero van en tres
        // transacciones. Entre el SELECT y el INSERT de la marca, otra entrega del mismo mensaje
        // ve "no procesado" y vuelve a ejecutar el efecto.
        boolean ejecutado;
        if (store.isProcessed(consumerName, messageId)) {
            log.debug("duplicado descartado: consumer={} message_id={}", consumerName, messageId);
            ejecutado = false;
        } else {
            effect.run(); // su propia transacción: el @Transactional del caso de uso
            store.tryMark(consumerName, messageId); // y la marca, en otra
            ejecutado = true;
        }
        // Se cuenta FUERA de la transacción: un contador incrementado dentro de una que luego
        // se revierte no se desincrementa, y la métrica mentiría sobre lo que llegó a comitear.
        counter(consumerName, ejecutado ? RESULT_OK : RESULT_DUPLICATE).increment();
        return ejecutado;
    }

    private Counter counter(String consumerName, String result) {
        return Counter.builder(METRIC_PROCESSED)
                .tag("consumer", consumerName)
                .tag("result", result)
                .register(meters);
    }
}
