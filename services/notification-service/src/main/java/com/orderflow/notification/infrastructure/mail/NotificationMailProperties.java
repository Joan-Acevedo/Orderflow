package com.orderflow.notification.infrastructure.mail;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Remitente y destinatario de los avisos (ADR-022). Los eventos no traen datos de contacto, así que
 * todos van al mismo buzón.
 */
@ConfigurationProperties("orderflow.notification")
public record NotificationMailProperties(String from, String to) {

    public NotificationMailProperties {
        // Sin dirección, cada envío fallaría y acabaría en la DLQ: mejor que no arranque
        if (from == null || from.isBlank() || to == null || to.isBlank()) {
            throw new IllegalStateException("orderflow.notification.from y orderflow.notification.to son obligatorias");
        }
    }
}
