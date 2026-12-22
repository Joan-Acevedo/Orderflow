package com.orderflow.notification.infrastructure.mail;

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.OptionalInt;
import java.util.Set;

import jakarta.mail.MessagingException;

import org.eclipse.angus.mail.smtp.SMTPAddressFailedException;
import org.eclipse.angus.mail.smtp.SMTPSendFailedException;
import org.springframework.mail.MailException;
import org.springframework.mail.MailSendException;

/**
 * El código con el que respondió el servidor SMTP a un envío fallido (ADR-022).
 *
 * <p>Hace falta buscarlo: Spring no lo pone en la cadena de causas de la {@link MailSendException},
 * sino en {@link MailSendException#getMessageExceptions()}, y JavaMail lo anida a su vez en
 * {@link MessagingException#getNextException()}. Sin código (no hubo servidor al otro lado, o
 * respondió con algo que no se puede leer) no hay respuesta que clasificar.
 */
final class SmtpReplyCodes {

    private SmtpReplyCodes() {}

    static OptionalInt of(MailException error) {
        Deque<Throwable> pendientes = new ArrayDeque<>();
        encolar(pendientes, error);
        if (error instanceof MailSendException envio) {
            for (Exception porMensaje : envio.getMessageExceptions()) {
                encolar(pendientes, porMensaje);
            }
        }
        // Una cadena de causas puede tener ciclos: sin esto, clasificar colgaría al consumidor
        Set<Throwable> vistas = Collections.newSetFromMap(new IdentityHashMap<>());
        while (!pendientes.isEmpty()) {
            Throwable actual = pendientes.poll();
            if (!vistas.add(actual)) {
                continue;
            }
            if (actual instanceof SMTPAddressFailedException rcpt) {
                return OptionalInt.of(rcpt.getReturnCode());
            }
            if (actual instanceof SMTPSendFailedException envio) {
                return OptionalInt.of(envio.getReturnCode());
            }
            if (actual instanceof MessagingException mensajeria) {
                encolar(pendientes, mensajeria.getNextException());
            }
            encolar(pendientes, actual.getCause());
        }
        return OptionalInt.empty();
    }

    /** {@code ArrayDeque} no admite null, y el final de una cadena de causas siempre lo es. */
    private static void encolar(Deque<Throwable> pendientes, Throwable error) {
        if (error != null) {
            pendientes.add(error);
        }
    }
}
