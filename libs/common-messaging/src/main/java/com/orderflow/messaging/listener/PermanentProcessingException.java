package com.orderflow.messaging.listener;

/**
 * La lanza un consumidor cuando sabe que reintentar este mensaje no sirve, y ninguna excepción
 * más concreta lo dice ya. El {@link ErrorClassifier} la manda directa a la DLQ.
 */
public class PermanentProcessingException extends RuntimeException {

    public PermanentProcessingException(String message) {
        super(message);
    }
}
