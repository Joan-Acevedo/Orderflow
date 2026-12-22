package com.orderflow.notification.domain;

/**
 * Los hitos de la orden que se avisan (RF-13, ADR-022). Uno por hecho terminal o de entrada: el
 * vencimiento de la saga no tiene el suyo porque siempre acaba en una cancelación, que sí avisa.
 *
 * <p>Con el {@code orderId} forma la clave única de {@code sent_notification}: el nombre se guarda
 * en la base, así que renombrar un valor es una migración.
 */
public enum NotificationType {
    ORDER_RECEIVED,
    ORDER_CONFIRMED,
    ORDER_CANCELLED
}
