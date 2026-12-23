package com.orderflow.notification.infrastructure.mail;

import java.nio.charset.StandardCharsets;
import java.util.OptionalInt;

import jakarta.mail.MessagingException;
import jakarta.mail.internet.MimeMessage;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.mail.MailPreparationException;
import org.springframework.mail.MailSendException;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Component;

import com.orderflow.messaging.listener.PermanentProcessingException;
import com.orderflow.notification.application.NotificationMailer;
import com.orderflow.notification.domain.Notification;

/**
 * Los avisos como email de texto plano por SMTP (ADR-022). El {@code orderId} va también en un header
 * propio, para buscar por orden sin depender del texto del asunto.
 */
@Component
public class SmtpNotificationMailer implements NotificationMailer {

    static final String ORDER_ID_HEADER = "X-Orderflow-Order-Id";

    private static final Logger log = LoggerFactory.getLogger(SmtpNotificationMailer.class);

    private final JavaMailSender mailSender;
    private final NotificationMailProperties properties;

    public SmtpNotificationMailer(JavaMailSender mailSender, NotificationMailProperties properties) {
        this.mailSender = mailSender;
        this.properties = properties;
    }

    /**
     * Un rechazo 5xx es la respuesta definitiva del servidor (destinatario inexistente, buzón que no
     * acepta): reintentarlo cuatro veces solo retrasa la DLQ doce minutos, así que sale como permanente.
     * Un 4xx, un timeout o una conexión rechazada pueden cambiar, y la excepción sale tal cual: el
     * clasificador la trata como transitoria (ADR-010, ADR-022).
     *
     * <p>Un {@code MailSendException} sin mensajes fallidos es la excepción con la que
     * {@code JavaMailSenderImpl} avisa de que solo falló el cierre (QUIT): el servidor ya respondió 250
     * al DATA y el email está entregado. Reintentarlo lo enviaría otra vez, así que cuenta como enviado.
     */
    @Override
    public void send(Notification notification) {
        try {
            mailSender.send(redactar(notification));
        } catch (MailSendException e) {
            if (e.getFailedMessages().isEmpty()) {
                log.warn(
                        "El SMTP aceptó el aviso de la orden {} pero falló al cerrar la conexión",
                        notification.orderId(),
                        e);
                return;
            }
            OptionalInt codigo = SmtpReplyCodes.of(e);
            if (codigo.isPresent() && codigo.getAsInt() / 100 == 5) {
                throw new PermanentProcessingException(
                        "El SMTP rechazó el aviso de la orden %s con %d"
                                .formatted(notification.orderId(), codigo.getAsInt()),
                        e);
            }
            throw e;
        }
    }

    private MimeMessage redactar(Notification notification) {
        MimeMessage mensaje = mailSender.createMimeMessage();
        try {
            MimeMessageHelper email = new MimeMessageHelper(mensaje, false, StandardCharsets.UTF_8.name());
            email.setFrom(properties.from());
            email.setTo(properties.to());
            email.setSubject(notification.subject());
            email.setText(notification.body());
            mensaje.setHeader(ORDER_ID_HEADER, notification.orderId().toString());
        } catch (MessagingException e) {
            throw new MailPreparationException("No se pudo redactar el aviso de " + notification.orderId(), e);
        }
        return mensaje;
    }
}
