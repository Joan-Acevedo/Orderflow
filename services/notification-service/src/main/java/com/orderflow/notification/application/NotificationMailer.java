package com.orderflow.notification.application;

import com.orderflow.notification.domain.Notification;

/** El canal por el que sale un aviso. Hoy, un email (ADR-022). */
public interface NotificationMailer {

    /**
     * Envía el aviso, o lanza. Un rechazo que no va a cambiar reintentando sale como permanente; el
     * resto, como transitorio, y el consumidor lo manda al escalón de retry.
     */
    void send(Notification notification);
}
