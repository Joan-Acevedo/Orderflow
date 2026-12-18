package com.orderflow.messaging.dlq;

/**
 * La API HTTP de management de RabbitMQ no respondió, o respondió algo que no es la lista de
 * mensajes: plugin caído, credenciales sin el tag {@code management}, URL mal configurada.
 */
public class ManagementApiException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public ManagementApiException(String message) {
        super(message);
    }

    public ManagementApiException(String message, Throwable cause) {
        super(message, cause);
    }
}
