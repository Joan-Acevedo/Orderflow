package com.orderflow.inventory.domain;

/** Estado de una reserva. {@code RELEASED} lo produce la compensación (tarea 3.6). */
public enum ReservationStatus {
    RESERVED,
    RELEASED
}
