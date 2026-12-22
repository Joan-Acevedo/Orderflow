package com.orderflow.notification.infrastructure.mail;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.OptionalInt;

import jakarta.mail.MessagingException;
import jakarta.mail.SendFailedException;
import jakarta.mail.Session;
import jakarta.mail.internet.AddressException;
import jakarta.mail.internet.InternetAddress;
import jakarta.mail.internet.MimeMessage;

import org.eclipse.angus.mail.smtp.SMTPAddressFailedException;
import org.junit.jupiter.api.Test;
import org.springframework.mail.MailSendException;

class SmtpReplyCodesTest {

    @Test
    void of_conRcptRechazado550_devuelve550() throws AddressException {
        assertThat(SmtpReplyCodes.of(rechazoDeRcpt(550))).isEqualTo(OptionalInt.of(550));
    }

    @Test
    void of_con451_devuelve451() throws AddressException {
        assertThat(SmtpReplyCodes.of(rechazoDeRcpt(451))).isEqualTo(OptionalInt.of(451));
    }

    @Test
    void of_sinCodigoSmtp_devuelveVacio() {
        // Lo que lanza JavaMail cuando no hay servidor al otro lado: nadie respondió con un código
        MailSendException sinServidor = new MailSendException(
                Map.of(mensaje(), new MessagingException("Couldn't connect to host, port: localhost, 1025")));

        assertThat(SmtpReplyCodes.of(sinServidor)).isEmpty();
    }

    @Test
    void of_conCadenaCiclica_terminaYDevuelveVacio() {
        // Una cadena de causas puede tener ciclos: recorrerla no puede colgar al consumidor
        MessagingException uno = new MessagingException("uno");
        MessagingException dos = new MessagingException("dos", uno);
        uno.setNextException(dos);

        assertThat(SmtpReplyCodes.of(new MailSendException(Map.of(mensaje(), uno))))
                .isEmpty();
    }

    /** Lo que lanza el transporte SMTP de Angus cuando el servidor rechaza el {@code RCPT TO}. */
    private static MailSendException rechazoDeRcpt(int codigo) throws AddressException {
        InternetAddress destinatario = new InternetAddress("customers@orderflow.test");
        SMTPAddressFailedException rechazo = new SMTPAddressFailedException(
                destinatario, "RCPT TO:<customers@orderflow.test>", codigo, codigo + " rechazado");
        SendFailedException envio = new SendFailedException(
                "Invalid Addresses", rechazo, new InternetAddress[0], new InternetAddress[0], new InternetAddress[] {
                    destinatario
                });
        return new MailSendException(Map.of(mensaje(), envio));
    }

    private static Object mensaje() {
        return new MimeMessage(Session.getInstance(new java.util.Properties()));
    }
}
