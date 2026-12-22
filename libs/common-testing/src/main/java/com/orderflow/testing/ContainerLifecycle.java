package com.orderflow.testing;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.Callable;

import org.awaitility.Awaitility;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.ContainerState;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.exception.NotModifiedException;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

/**
 * Para y arranca un contenedor de Testcontainers sin recrearlo: es el "matar la dependencia"
 * que necesitan {@code OutboxAtomicityIT} y la suite de caos (§7.3).
 *
 * <p>No se usa {@code container.stop()} porque ese método DESTRUYE el contenedor y el siguiente
 * {@code start()} crea otro distinto. Aquí se va por el cliente de Docker sobre el mismo id, con
 * los puertos del host fijados por {@link SharedContainers} — sin esa fijación, Docker
 * reasigna un puerto efímero nuevo al arrancar y la aplicación quedaría hablándole a un puerto
 * muerto (síntoma real observado: {@code Connection refused} indefinido tras "levantar" el broker).
 *
 * <p>{@link #start} no vuelve hasta que un cliente de verdad completa la conexión. No basta con que
 * el puerto del host acepte TCP: el proxy de puertos de Docker lo acepta en cuanto el contenedor
 * está "running", aunque dentro no escuche nadie, y cierra al primer byte. Con esa espera, la clase
 * de test que venía después recibía un {@code EOFException} en el handshake AMQP con el broker aún
 * arrancando (síntoma real: {@code DlqAdminIT} fallaba entero en CI, detrás de
 * {@code OutboxAtomicityIT}).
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

    /** Arranca el contenedor y espera a que acepte clientes de verdad, no solo TCP. */
    public static void start(ContainerState container) {
        // antes de tocar Docker: con un tipo desconocido no hay forma honesta de decir "listo"
        Callable<Boolean> aceptaClientes = clienteDe(container);
        try {
            docker().startContainerCmd(container.getContainerId()).exec();
        } catch (NotModifiedException yaEstabaCorriendo) {
            // 304: idempotente a propósito, para que un @AfterEach de restauración pueda
            // llamarse siempre sin saber si el test ya levantó el contenedor
        }
        esperarEstadoDocker(container, true);
        Awaitility.await("el contenedor %s acepta clientes".formatted(container.getContainerId()))
                .atMost(ESPERA_MAXIMA)
                .pollInterval(Duration.ofMillis(250))
                // mientras arranca, el intento falla con EOF o "connection refused": se reintenta
                .ignoreExceptions()
                .until(aceptaClientes);
    }

    private static Callable<Boolean> clienteDe(ContainerState container) {
        if (container instanceof RabbitMQContainer broker) {
            // RabbitMQ abre el listener AMQP el último, después del HTTP de management: si un
            // cliente AMQP conecta, la API de management ya responde (ContainerLifecycleIT)
            return () -> aceptaConexionAmqp(broker);
        }
        if (container instanceof PostgreSQLContainer<?> postgres) {
            // Mientras recupera tras el arranque, Postgres acepta el TCP y rechaza la sesión con
            // "the database system is starting up". Solo una consulta dice que ya atiende.
            return () -> respondeConsulta(postgres);
        }
        throw new IllegalArgumentException(
                "ContainerLifecycle no sabe cuándo %s acepta clientes: añade aquí su comprobación con un cliente real"
                        .formatted(container.getClass().getSimpleName()));
    }

    private static boolean aceptaConexionAmqp(RabbitMQContainer broker) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(broker.getHost());
        factory.setPort(broker.getAmqpPort());
        factory.setUsername(broker.getAdminUsername());
        factory.setPassword(broker.getAdminPassword());
        factory.setAutomaticRecoveryEnabled(false);
        factory.setConnectionTimeout(1_000);
        try (Connection conexion = factory.newConnection("container-lifecycle")) {
            return conexion.isOpen();
        }
    }

    private static boolean respondeConsulta(PostgreSQLContainer<?> postgres) throws SQLException {
        Properties credenciales = new Properties();
        credenciales.setProperty("user", postgres.getUsername());
        credenciales.setProperty("password", postgres.getPassword());
        // en segundos: sin esto, un intento contra el puerto aún cerrado esperaría el defecto del
        // driver (10 s) y cada vuelta de la espera tardaría lo mismo
        credenciales.setProperty("connectTimeout", "1");
        try (java.sql.Connection conexion = DriverManager.getConnection(postgres.getJdbcUrl(), credenciales);
                Statement sentencia = conexion.createStatement()) {
            return sentencia.execute("SELECT 1");
        }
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

    private static DockerClient docker() {
        return DockerClientFactory.instance().client();
    }
}
