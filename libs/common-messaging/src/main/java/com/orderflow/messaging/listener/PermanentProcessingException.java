package com.orderflow.messaging.listener;

/**
 * La lanza un consumidor cuando sabe que reintentar este mensaje no sirve, y ninguna excepción
 * más concreta lo dice ya. El {@link ErrorClassifier} la manda directa a la DLQ.
 */
public class PermanentProcessingException extends RuntimeException {

    public PermanentProcessingException(String message) {
        super(message);
    }

    /**
     * Para cuando el consumidor reconoce como permanente una excepción que el clasificador no puede
     * conocer, como una de su propio dominio. La causa se conserva: el diagnóstico de la DLQ
     * describe la causa raíz (ADR-012), no este envoltorio.
     */
    public PermanentProcessingException(String message, Throwable cause) {
        super(message, cause);
    }
}
