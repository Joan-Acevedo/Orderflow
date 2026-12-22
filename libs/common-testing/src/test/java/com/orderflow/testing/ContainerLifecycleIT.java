package com.orderflow.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Base64;
import java.util.Properties;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;

import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

/**
 * Lo que promete {@link ContainerLifecycle#start}: cuando vuelve, un cliente de verdad ya puede
 * usar el broker. Por eso se comprueba sin reintentos y justo después de {@code start()}.
 *
 * <p>El proxy de puertos de Docker acepta el TCP en el puerto del host en cuanto el contenedor está
 * {@code running}, aunque dentro no escuche nadie todavía, y cierra la conexión al primer byte. Una
 * espera que solo abra ese socket vuelve con RabbitMQ aún arrancando: la clase que corría después de
 * {@code OutboxAtomicityIT} fallaba entera con un {@code EOFException} en el handshake AMQP.
 */
class ContainerLifecycleIT {

    private static final RabbitMQContainer RABBITMQ = SharedContainers.RABBITMQ;
    private static final PostgreSQLContainer<?> POSTGRES = SharedContainers.POSTGRES;

    @AfterEach
    void dejarLosContenedoresArriba() {
        // compartidos con el resto de la JVM: devolverlos como estaban no es opcional
        ContainerLifecycle.start(RABBITMQ);
        ContainerLifecycle.start(POSTGRES);
    }

    @Test
    void start_trasUnStop_vuelveConElBrokerAceptandoAmqpYLaApiDeManagement() throws Exception {
        ContainerLifecycle.stop(RABBITMQ);

        ContainerLifecycle.start(RABBITMQ);

        try (Connection conexion = amqp().newConnection("container-lifecycle-it")) {
            assertThat(conexion.isOpen()).isTrue();
        }
        // RabbitMQ abre el listener AMQP el último, después del de management; si eso cambiara,
        // un start() que solo mirase AMQP dejaría la API de management sin levantar
        assertThat(overviewDeManagement().statusCode()).isEqualTo(200);
    }

    /**
     * La suite de caos para Postgres con la pila e2e conectada (ADR-018). Al volver de
     * {@code start()}, la consulta tiene que ir a la primera: si fallara con "the database system
     * is starting up", la espera habría vuelto antes de tiempo.
     */
    @Test
    void start_trasUnStop_vuelveConPostgresRespondiendoConsultasConElMismoPuerto() throws Exception {
        String urlAntes = POSTGRES.getJdbcUrl();

        ContainerLifecycle.stop(POSTGRES);
        // control negativo: si con el contenedor parado también se pudiera consultar, el test de
        // abajo no distinguiría "volvió" de "nunca se fue"
        assertThatThrownBy(() -> consultar(urlAntes)).isInstanceOf(SQLException.class);

        ContainerLifecycle.start(POSTGRES);

        // la misma URL de antes: los servicios no se reconfiguran, solo reconectan
        assertThat(consultar(urlAntes)).isEqualTo(1);
    }

    private static int consultar(String url) throws SQLException {
        Properties credenciales = new Properties();
        credenciales.setProperty("user", POSTGRES.getUsername());
        credenciales.setProperty("password", POSTGRES.getPassword());
        credenciales.setProperty("connectTimeout", "2");
        try (java.sql.Connection conexion = DriverManager.getConnection(url, credenciales);
                Statement sentencia = conexion.createStatement();
                ResultSet fila = sentencia.executeQuery("SELECT 1")) {
            fila.next();
            return fila.getInt(1);
        }
    }

    private static ConnectionFactory amqp() {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(RABBITMQ.getHost());
        factory.setPort(RABBITMQ.getAmqpPort());
        factory.setUsername(RABBITMQ.getAdminUsername());
        factory.setPassword(RABBITMQ.getAdminPassword());
        factory.setAutomaticRecoveryEnabled(false);
        return factory;
    }

    private static HttpResponse<String> overviewDeManagement() throws Exception {
        String credenciales = Base64.getEncoder()
                .encodeToString((RABBITMQ.getAdminUsername() + ":" + RABBITMQ.getAdminPassword())
                        .getBytes(StandardCharsets.UTF_8));
        HttpRequest peticion = HttpRequest.newBuilder(URI.create(RABBITMQ.getHttpUrl() + "/api/overview"))
                .header("Authorization", "Basic " + credenciales)
                .GET()
                .build();
        // HTTP/1.1 como en DeadLetterBrowser: la API de management no acepta el upgrade a h2c
        try (HttpClient cliente =
                HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
            return cliente.send(peticion, HttpResponse.BodyHandlers.ofString());
        }
    }
}
