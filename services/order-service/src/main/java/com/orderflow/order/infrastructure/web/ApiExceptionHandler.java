package com.orderflow.order.infrastructure.web;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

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

    // Sin handler genérico de IllegalArgumentException a propósito: el bean validation ya
    // cubre toda entrada del cliente; si el dominio lanza, es un bug y debe verse como 500.
}
