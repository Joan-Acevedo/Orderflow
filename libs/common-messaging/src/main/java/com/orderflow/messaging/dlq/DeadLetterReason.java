package com.orderflow.messaging.dlq;

/**
 * Por qué un mensaje acabó en la DLQ. Viaja en {@code x-death-reason} (ADR-012) y separa un
 * mensaje roto de una dependencia que estuvo caída doce minutos.
 */
public enum DeadLetterReason {

    /** El mismo mensaje fallará igual dentro de diez minutos (ADR-010). No se reintentó. */
    PERMANENT("permanent"),

    /** Transitorio que pasó por todos los escalones sin mejorar. */
    RETRIES_EXHAUSTED("retries-exhausted"),

    /** Transitorio con reintentos por gastar, pero su copia no quedó a salvo en el escalón. */
    RETRY_UNAVAILABLE("retry-unavailable");

    private final String headerValue;

    DeadLetterReason(String headerValue) {
        this.headerValue = headerValue;
    }

    /** Lo que se escribe en el header: estable, en minúsculas, apto para filtrar en el peek. */
    public String headerValue() {
        return headerValue;
    }
}
