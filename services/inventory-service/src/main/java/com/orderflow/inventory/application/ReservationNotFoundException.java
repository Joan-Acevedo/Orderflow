package com.orderflow.inventory.application;

import java.util.UUID;

import com.orderflow.messaging.listener.PermanentProcessingException;

/**
 * Llegó una liberación de stock para una orden que no tiene reserva en este servicio (ADR-015).
 *
 * <p>Por causalidad no puede pasar: {@code payment-service} solo cobra al recibir
 * {@code inventory.reserved.v1}, y ese evento se escribe en el outbox en la misma transacción que
 * la reserva. Si pasa, es un bug o una manipulación a mano. Es <b>permanente</b> porque esperar no
 * va a crear la reserva, y va a la DLQ porque un ack silencioso dejaría la orden en
 * {@code COMPENSATING} para siempre sin ninguna señal.
 */
public class ReservationNotFoundException extends PermanentProcessingException {

    public ReservationNotFoundException(UUID orderId) {
        super("No hay reserva que liberar para la orden %s".formatted(orderId));
    }
}
