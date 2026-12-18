package com.orderflow.order.application;

import java.util.UUID;

import com.orderflow.order.domain.OrderStatus;

/**
 * Un evento de la saga llegó antes que el que la orden necesita para atenderlo (ADR-011). Esperar
 * lo arregla: el {@code ErrorClassifier} lo trata como transitorio y el mensaje vuelve desde un
 * escalón de retry.
 *
 * <p>Se <b>lanza</b>, no se devuelve. Solo así el {@code IdempotentHandler} revierte la marca de
 * {@code processed_message} junto con el resto de la transacción. Si comiteara, el reintento se
 * descartaría como duplicado y el evento se perdería igual que antes.
 *
 * <p>No guarda la traza de la pila: es un desenlace previsto, no un fallo, y el dispatcher lo
 * registra en cada intento. Con la pila entera, cada reordenación llenaría el log de ruido.
 */
public class EarlySagaEventException extends RuntimeException {

    public EarlySagaEventException(String eventType, UUID orderId, OrderStatus current, OrderStatus needed) {
        super(
                "%s llegó antes de tiempo para la orden %s: está en %s y el evento necesita %s; se reintenta"
                        .formatted(eventType, orderId, current, needed),
                null,
                false,
                false);
    }
}
