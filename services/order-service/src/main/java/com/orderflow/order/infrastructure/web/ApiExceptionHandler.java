package com.orderflow.order.infrastructure.web;

import org.springframework.amqp.AmqpException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import com.orderflow.messaging.dlq.DeadLetterQueueNotFoundException;
import com.orderflow.messaging.dlq.ManagementApiException;
import com.orderflow.order.application.OrderNotFoundException;

/**
 * Errores de negocio → ProblemDetail (RFC 9457). Los de validación de bean los convierte
 * Spring solo con spring.mvc.problemdetails.enabled=true.
 */
@RestControllerAdvice
public class ApiExceptionHandler {

    @ExceptionHandler(OrderNotFoundException.class)
    public ProblemDetail orderNotFound(OrderNotFoundException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler(IdempotencyKeyConflictException.class)
    public ProblemDetail idempotencyKeyConflict(IdempotencyKeyConflictException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.UNPROCESSABLE_ENTITY, e.getMessage());
    }

    @ExceptionHandler(DeadLetterQueueNotFoundException.class)
    public ProblemDetail deadLetterQueueNotFound(DeadLetterQueueNotFoundException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    }

    /** La API de management es una dependencia de este endpoint: si falla, el 502 lo dice. */
    @ExceptionHandler(ManagementApiException.class)
    public ProblemDetail managementApi(ManagementApiException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_GATEWAY, e.getMessage());
    }

    /**
     * El broker no responde en una petición que lo necesita (hoy, solo la administración de DLQ).
     * El replay ya convierte un fallo a medias en su propio 503 con lo republicado; esto cubre el
     * fallo antes de empezar, que no deja nada a medias.
     */
    @ExceptionHandler(AmqpException.class)
    public ProblemDetail brokerUnavailable(AmqpException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "El broker no responde: " + e);
    }

    // Sin handler genérico de IllegalArgumentException a propósito: el bean validation ya
    // cubre toda entrada del cliente; si el dominio lanza, es un bug y debe verse como 500.
}
