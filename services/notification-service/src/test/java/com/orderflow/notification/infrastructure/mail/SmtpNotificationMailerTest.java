package com.orderflow.notification.infrastructure.mail;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.Test;
import org.springframework.mail.javamail.JavaMailSenderImpl;

import com.orderflow.notification.domain.Notification;

class SmtpNotificationMailerTest {

    @Test
    void send_servidorAceptaElEmailYNoRespondeAlQuit_noLanza() throws Exception {
        try (SmtpQueNoRespondeAlQuit servidor = new SmtpQueNoRespondeAlQuit()) {
            SmtpNotificationMailer mailer = new SmtpNotificationMailer(
                    remitenteHacia(servidor.puerto()),
                    new NotificationMailProperties("orderflow@orderflow.test", "customers@orderflow.test"));
            Notification aviso = Notification.confirmed(UUID.randomUUID(), Instant.parse("2026-12-22T10:00:00Z"));

            // El 250 al DATA ya llegó: el email está entregado. Que el cierre falle no puede pedir un
            // reintento, porque el reintento lo enviaría otra vez.
            assertThatCode(() -> mailer.send(aviso)).doesNotThrowAnyException();
            assertThat(servidor.recibidos()).singleElement().asString().contains(aviso.subject());
        }
    }

    private static JavaMailSenderImpl remitenteHacia(int puerto) {
        JavaMailSenderImpl remitente = new JavaMailSenderImpl();
        remitente.setHost(InetAddress.getLoopbackAddress().getHostAddress());
        remitente.setPort(puerto);
        Properties propiedades = new Properties();
        propiedades.put("mail.smtp.connectiontimeout", "2000");
        // Corto para que la espera de la respuesta al QUIT venza pronto; lo demás responde al momento
        propiedades.put("mail.smtp.timeout", "300");
        remitente.setJavaMailProperties(propiedades);
        return remitente;
    }

    /**
     * Un SMTP mínimo que acepta todo y, al llegar el QUIT, calla: el cliente espera el 221 hasta su
     * timeout de lectura, igual que con un relay que tarda en cerrar o una conexión que cae tras el 250.
     */
    private static final class SmtpQueNoRespondeAlQuit implements AutoCloseable {

        private final ServerSocket socket;
        private final Thread hilo;
        private final List<String> recibidos = new CopyOnWriteArrayList<>();

        SmtpQueNoRespondeAlQuit() throws IOException {
            socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
            hilo = Thread.ofVirtual().start(this::atender);
        }

        int puerto() {
            return socket.getLocalPort();
        }

        List<String> recibidos() {
            return recibidos;
        }

        private void atender() {
            try (Socket cliente = socket.accept();
                    BufferedReader entrada = new BufferedReader(
                            new InputStreamReader(cliente.getInputStream(), StandardCharsets.US_ASCII));
                    Writer salida = new OutputStreamWriter(cliente.getOutputStream(), StandardCharsets.US_ASCII)) {
                responder(salida, "220 localhost ESMTP");
                String linea;
                while ((linea = entrada.readLine()) != null) {
                    String comando = linea.toUpperCase(Locale.ROOT);
                    if (comando.startsWith("EHLO") || comando.startsWith("HELO")) {
                        responder(salida, "250 localhost");
                    } else if (comando.startsWith("MAIL") || comando.startsWith("RCPT")) {
                        responder(salida, "250 OK");
                    } else if (comando.equals("DATA")) {
                        responder(salida, "354 Termina con <CRLF>.<CRLF>");
                        StringBuilder email = new StringBuilder();
                        while ((linea = entrada.readLine()) != null && !linea.equals(".")) {
                            email.append(linea).append('\n');
                        }
                        recibidos.add(email.toString());
                        responder(salida, "250 OK queued");
                    }
                    // El QUIT, y cualquier otra cosa, no recibe respuesta
                }
            } catch (IOException e) {
                // El cliente cerró la conexión, o el test cerró el socket: no hay nada más que atender
            }
        }

        private static void responder(Writer salida, String respuesta) throws IOException {
            salida.write(respuesta + "\r\n");
            salida.flush();
        }

        @Override
        public void close() throws IOException {
            socket.close();
            try {
                hilo.join(Duration.ofSeconds(2));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
