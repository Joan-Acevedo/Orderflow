package com.orderflow.messaging.dlq;

import java.net.URI;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Administración de las DLQ (RF-10, ADR-013). Apagada por defecto: la enciende el servicio que
 * expone el endpoint, hoy {@code order-service}.
 *
 * <p>Las credenciales de la API de management son las de la conexión AMQP: ese usuario necesita
 * el tag {@code management}.
 *
 * @param managementUrl raíz de la API HTTP de management, sin {@code /api}
 */
@ConfigurationProperties("orderflow.dlq.admin")
public record DeadLetterAdminProperties(
        boolean enabled,
        @DefaultValue("http://localhost:15672") URI managementUrl) {}
