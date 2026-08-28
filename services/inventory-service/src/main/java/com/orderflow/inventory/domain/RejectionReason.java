package com.orderflow.inventory.domain;

/**
 * Por qué no se pudo reservar. Se traduce a
 * {@code InventoryReservationFailedV1.Reason} en la capa de aplicación: el dominio no conoce
 * el contrato de eventos (invariante 4).
 */
public enum RejectionReason {
    /** El SKU existe pero no hay unidades suficientes. */
    OUT_OF_STOCK,
    /** El SKU no está en el catálogo de este servicio. */
    UNKNOWN_SKU
}
