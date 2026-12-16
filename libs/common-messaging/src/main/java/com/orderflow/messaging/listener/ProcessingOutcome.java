package com.orderflow.messaging.listener;

import java.util.Objects;

/**
 * Cómo terminó el intento de procesar un mensaje (docs/PLAN.md §5.3). Sellado: quien decide qué
 * se hace con el mensaje está obligado a contestar a los tres casos.
 *
 * <p>Los consumidores <b>no</b> devuelven esto: lanzan, y el {@link ManualAckDispatcher} traduce
 * la excepción. Devolver {@code Transient} sería terminar sin lanzar, el {@code
 * IdempotentHandler} comitearía la marca del mensaje y el reintento lo descartaría como
 * duplicado sin que su efecto hubiera ocurrido nunca (ADR-010).
 */
public sealed interface ProcessingOutcome {

    /** El efecto comiteó, o era un duplicado. El mensaje se confirma. */
    record Ok() implements ProcessingOutcome {}

    /** Puede mejorar esperando: base ocupada, broker caído, o un fallo que nadie ha previsto. */
    record Transient(RuntimeException cause) implements ProcessingOutcome {
        public Transient {
            Objects.requireNonNull(cause, "cause");
        }
    }

    /** El mismo mensaje fallará igual dentro de diez minutos. No se reintenta. */
    record Permanent(RuntimeException cause) implements ProcessingOutcome {
        public Permanent {
            Objects.requireNonNull(cause, "cause");
        }
    }
}
