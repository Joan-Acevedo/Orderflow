package com.orderflow.notification.application;

import com.orderflow.notification.domain.Notification;

/** Los avisos ya enviados, uno por orden y hito (ADR-022). */
public interface SentNotificationRepository {

    /**
     * Apunta el aviso si nadie lo ha apuntado antes para esa orden y ese hito.
     *
     * <p>Con dos intentos simultáneos, el segundo espera a que el primero comitee o se revierta: así,
     * si el primer envío falla, el segundo no se lo salta.
     *
     * @return {@code true} si la fila es nueva y hay que enviar; {@code false} si el hito ya se avisó
     */
    boolean tryRecord(Notification notification, String sourceMessageId);
}
