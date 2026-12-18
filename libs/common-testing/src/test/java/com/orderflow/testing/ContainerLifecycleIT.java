package com.orderflow.testing;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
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

    @AfterEach
    void dejarElBrokerArriba() {
        // compartido con el resto de la JVM: devolverlo como estaba no es opcional
        ContainerLifecycle.start(RABBITMQ);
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
