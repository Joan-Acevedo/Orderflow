package com.orderflow.messaging.dlq;

/** La DLQ pedida no existe en el broker. Un nombre mal escrito, no un fallo del sistema. */
public class DeadLetterQueueNotFoundException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public DeadLetterQueueNotFoundException(String queue) {
        super("No existe la cola '%s'".formatted(queue));
    }
}
