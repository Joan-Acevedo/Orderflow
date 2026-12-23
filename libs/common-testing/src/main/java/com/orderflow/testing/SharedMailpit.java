package com.orderflow.testing;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/**
 * El servidor SMTP de la suite: un Mailpit por JVM (ADR-022), para quien manda emails de verdad
 * ({@code notification-service} y el e2e).
 *
 * <p>No vive en {@link SharedContainers} a propósito: aquel arranca sus contenedores al cargarse la
 * clase, y todos los módulos que tocan Postgres pagarían un Mailpit que no usan. Aquí arranca la
 * primera vez que alguien pide una coordenada (patrón <i>holder</i>).
 *
 * <p>El modo <i>chaos</i> va encendido: con él, {@link MailpitProbe#rejectRecipients} hace que el SMTP
 * rechace con el código que se le pida, sin parar el contenedor. Es la única forma de probar un 4xx
 * frente a un 5xx. Quien lo active es responsable de apagarlo: el contenedor es compartido.
 */
public final class SharedMailpit {

    /** La misma que el compose: lo que pasa en los tests es lo que se ve en la demo. */
    public static final String IMAGE = "axllent/mailpit:v1.35.1";

    public static final int SMTP_PORT = 1025;
    public static final int HTTP_PORT = 8025;

    private SharedMailpit() {}

    public static GenericContainer<?> container() {
        return Holder.MAILPIT;
    }

    public static String smtpHost() {
        return container().getHost();
    }

    public static int smtpPort() {
        return container().getMappedPort(SMTP_PORT);
    }

    /** La API HTTP y la interfaz web: {@code http://host:puerto}. */
    public static String httpUrl() {
        return "http://%s:%d".formatted(container().getHost(), container().getMappedPort(HTTP_PORT));
    }

    /** Un cliente de la API ya apuntado a este contenedor. */
    public static MailpitProbe probe() {
        return new MailpitProbe(httpUrl());
    }

    private static final class Holder {

        @SuppressWarnings("resource") // vive lo que la JVM; lo limpia Ryuk, como los de SharedContainers
        private static final GenericContainer<?> MAILPIT = new GenericContainer<>(DockerImageName.parse(IMAGE))
                .withEnv("MP_ENABLE_CHAOS", "true")
                .withExposedPorts(SMTP_PORT, HTTP_PORT)
                .waitingFor(Wait.forHttp("/readyz").forPort(HTTP_PORT));

        static {
            MAILPIT.start();
        }
    }
}
