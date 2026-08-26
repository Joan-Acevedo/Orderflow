package com.orderflow.testing;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.util.List;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;

/**
 * Base de los tests de integración: Postgres y RabbitMQ reales (invariante 6: cero H2).
 *
 * <p>Los contenedores se arrancan a mano en un bloque {@code static} (patrón "singleton
 * container") y NO con {@code @Testcontainers}/{@code @Container}: esa extensión ata el ciclo de
 * vida a la CLASE de test, de modo que el contenedor se destruye al terminar cada una y el
 * siguiente arranca con la base vacía — mientras Spring reutiliza su contexto cacheado y no
 * vuelve a migrar (síntoma real observado: {@code relation "orders" does not exist} en la segunda
 * clase de la suite). Arrancados así, viven una vez por JVM y los limpia Ryuk al terminar.
 * {@code @ServiceConnection} cablea las propiedades de conexión solo, sin
 * {@code @DynamicPropertySource} a mano.
 *
 * <p><b>Los puertos del host se fijan a propósito.</b> Con el binding dinámico que usa
 * Testcontainers por defecto, Docker asigna un puerto efímero NUEVO en cada arranque del
 * contenedor (medido: 32854 → 32862 tras un stop/start), de modo que la aplicación bajo test
 * seguiría apuntando al puerto viejo y el "reinicio del broker" de {@link ContainerLifecycle}
 * sería en realidad un broker inalcanzable. Con el puerto fijado en el HostConfig, el ciclo
 * stop/start lo conserva y la reconexión ocurre de verdad.
 *
 * <p>Quien pare un contenedor es responsable de volver a levantarlo: son compartidos.
 */
@SpringBootTest
public abstract class AbstractIntegrationTest {

    @ServiceConnection
    protected static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:17-alpine");

    @ServiceConnection
    protected static final RabbitMQContainer RABBITMQ = new RabbitMQContainer("rabbitmq:4.3-management-alpine");

    static {
        POSTGRES.setPortBindings(List.of(puertoLibre() + ":5432"));
        // se fijan los DOS puertos expuestos: si uno quedara dinámico, getMappedPort devolvería
        // el valor cacheado antes del reinicio y apuntaría a la nada
        RABBITMQ.setPortBindings(List.of(puertoLibre() + ":5672", puertoLibre() + ":15672"));
        POSTGRES.start();
        RABBITMQ.start();
    }

    /**
     * Puerto libre del sistema. Hay una ventana de carrera entre cerrar el socket y que Docker
     * lo tome; es la técnica estándar y en la práctica no falla porque el kernel no reasigna
     * un puerto recién liberado de inmediato.
     */
    private static int puertoLibre() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException("No hay puertos libres para los contenedores de test", e);
        }
    }
}
