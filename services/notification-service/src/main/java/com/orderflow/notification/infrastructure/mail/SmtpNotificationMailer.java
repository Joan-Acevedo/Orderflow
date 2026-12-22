package com.orderflow.notification.infrastructure.mail;

import java.nio.charset.StandardCharsets;

import jakarta.mail.MessagingException;
import jakarta.mail.internet.MimeMessage;

import org.springframework.mail.MailPreparationException;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Component;

import com.orderflow.notification.application.NotificationMailer;
import com.orderflow.notification.domain.Notification;

/**
 * Los avisos como email de texto plano por SMTP (ADR-022). El {@code orderId} va también en un header
 * propio, para buscar por orden sin depender del texto del asunto.
 */
@Component
public class SmtpNotificationMailer implements NotificationMailer {

    static final String ORDER_ID_HEADER = "X-Orderflow-Order-Id";

    private final JavaMailSender mailSender;
    private final NotificationMailProperties properties;

    public SmtpNotificationMailer(JavaMailSender mailSender, NotificationMailProperties properties) {
        this.mailSender = mailSender;
        this.properties = properties;
    }

    @Override
    public void send(Notification notification) {
        mailSender.send(redactar(notification));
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
