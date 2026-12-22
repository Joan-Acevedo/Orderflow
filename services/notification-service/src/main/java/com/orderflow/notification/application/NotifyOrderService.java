package com.orderflow.notification.application;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.orderflow.notification.domain.Notification;

/**
 * Avisa de un hito de la orden (RF-13), una vez por hito (ADR-022).
 *
 * <p>Corre dentro de la transacción del {@code IdempotentHandler}, que ya marcó el mensaje. El orden
 * es lo que da la garantía: primero se apunta el aviso y después se envía. Si el envío falla, se
 * revierten la fila y la marca, y el reintento vuelve a empezar. Si el envío sale y lo que falla es el
 * commit, el reintento lo envía otra vez: es la ventana <i>at-least-once</i> que documenta §5.2.
 */
@Service
public class NotifyOrderService {

    private static final Logger log = LoggerFactory.getLogger(NotifyOrderService.class);

    private final SentNotificationRepository sentNotifications;
    private final NotificationMailer mailer;

    public NotifyOrderService(SentNotificationRepository sentNotifications, NotificationMailer mailer) {
        this.sentNotifications = sentNotifications;
        this.mailer = mailer;
    }

    /** @return {@code true} si se envió; {@code false} si ese hito de la orden ya estaba avisado */
    @Transactional
    public boolean notify(Notification notification, String sourceMessageId) {
        if (!sentNotifications.tryRecord(notification, sourceMessageId)) {
            log.debug(
                    "{} de la orden {} ya avisado; message_id={} no envía otro",
                    notification.type(),
                    notification.orderId(),
                    sourceMessageId);
            return false;
        }
        mailer.send(notification);
        return true;
    }
}
