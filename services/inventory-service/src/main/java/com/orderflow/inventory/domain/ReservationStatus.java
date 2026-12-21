package com.orderflow.inventory.domain;

/**
 * Estado de una reserva. {@code RELEASED} lo produce la compensación (tarea 3.6), o nace así en la
 * lápida de una orden que venció antes de reservar (tarea 3.7, ADR-016).
 */
public enum ReservationStatus {
    RESERVED,
    RELEASED
}
