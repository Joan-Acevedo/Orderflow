package com.orderflow.testing;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;

import org.awaitility.Awaitility;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.ContainerState;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.exception.NotModifiedException;

/**
 * Para y arranca un contenedor de Testcontainers sin recrearlo: es el "matar la dependencia"
 * que necesitan {@code OutboxAtomicityIT} y la suite de caos (§7.3).
 *
 * <p>No se usa {@code container.stop()} porque ese método DESTRUYE el contenedor y el siguiente
 * {@code start()} crea otro distinto. Aquí se va por el cliente de Docker sobre el mismo id, con
 * los puertos del host fijados por {@link AbstractIntegrationTest} — sin esa fijación, Docker
 * reasigna un puerto efímero nuevo al arrancar y la aplicación quedaría hablándole a un puerto
 * muerto (síntoma real observado: {@code Connection refused} indefinido tras "levantar" el broker).
 *
 * <p>{@link #start} no vuelve hasta que el puerto acepta conexiones TCP: que Docker reporte el
 * contenedor "running" no significa que el servicio de dentro ya escuche.
 */
public final class ContainerLifecycle {

    private static final Duration ESPERA_MAXIMA = Duration.ofSeconds(90);

    private ContainerLifecycle() {}

    public static void stop(ContainerState container) {
        try {
            docker().stopContainerCmd(container.getContainerId()).exec();
        } catch (NotModifiedException yaEstabaParado) {
            // 304 de Docker: pedir "para" a algo ya parado es un no-op, no un error
        }
        esperarEstadoDocker(container, false);
    }

    /** Arranca el contenedor y espera a que su primer puerto expuesto acepte conexiones. */
    public static void start(ContainerState container) {
        try {
            docker().startContainerCmd(container.getContainerId()).exec();
        } catch (NotModifiedException yaEstabaCorriendo) {
            // 304: idempotente a propósito, para que un @AfterEach de restauración pueda
            // llamarse siempre sin saber si el test ya levantó el contenedor
        }
        esperarEstadoDocker(container, true);
        esperarPuertoAbierto(container.getHost(), container.getFirstMappedPort());
    }

    private static void esperarEstadoDocker(ContainerState container, boolean corriendo) {
        // Awaitility con timeout explícito, nunca Thread.sleep: docker stop/start es asíncrono
        Awaitility.await("docker reporta running=" + corriendo)
                .atMost(ESPERA_MAXIMA)
                .pollInterval(Duration.ofMillis(200))
                // durante un stop/start es justo cuando la API de Docker responde peor:
                // un hipo transitorio debe reintentarse, no abortar la espera
                .ignoreExceptions()
                .until(() -> Boolean.TRUE.equals(docker().inspectContainerCmd(container.getContainerId())
                                .exec()
                                .getState()
                                .getRunning())
                        == corriendo);
    }

    private static void esperarPuertoAbierto(String host, int puerto) {
        Awaitility.await("el servicio acepta conexiones en " + host + ":" + puerto)
                .atMost(ESPERA_MAXIMA)
                .pollInterval(Duration.ofMillis(250))
                .ignoreExceptions()
                .until(() -> {
                    try (Socket socket = new Socket()) {
                        socket.connect(new InetSocketAddress(host, puerto), 1_000);
                        return true;
                    } catch (IOException noEscuchaAun) {
                        return false;
                    }
                });
    }

    private static DockerClient docker() {
        return DockerClientFactory.instance().client();
    }
}
