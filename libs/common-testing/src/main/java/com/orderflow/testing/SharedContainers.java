package com.orderflow.testing;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.util.List;

import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;

/**
 * Los contenedores de infraestructura de toda la suite: un Postgres y un RabbitMQ por JVM.
 *
 * <p>Se arrancan a mano en un bloque {@code static} (patrón "singleton container") y NO con
 * {@code @Testcontainers}/{@code @Container}: esa extensión ata el ciclo de vida a la CLASE de
 * test, de modo que el contenedor se destruye al terminar cada una y el siguiente arranca con la
 * base vacía — mientras Spring reutiliza su contexto cacheado y no vuelve a migrar (síntoma real
 * observado: {@code relation "orders" does not exist} en la segunda clase de la suite).
 * Arrancados así, viven una vez por JVM y los limpia Ryuk al terminar.
 *
 * <p><b>Los puertos del host se fijan a propósito.</b> Con el binding dinámico que usa
 * Testcontainers por defecto, Docker asigna un puerto efímero NUEVO en cada arranque del
 * contenedor (medido: 32854 → 32862 tras un stop/start), de modo que la aplicación bajo test
 * seguiría apuntando al puerto viejo y el "reinicio del broker" de {@link ContainerLifecycle}
 * sería en realidad un broker inalcanzable. Con el puerto fijado en el HostConfig, el ciclo
 * stop/start lo conserva y la reconexión ocurre de verdad.
 *
 * <p>Vive aparte de {@link AbstractIntegrationTest} porque hay dos clases de consumidor y solo
 * uno de ellos es un test de Spring: los tests por servicio heredan de aquella y dejan que
 * {@code @ServiceConnection} les cablee la conexión, mientras que el módulo {@code e2e-tests}
 * levanta VARIOS contextos a mano y necesita las coordenadas en crudo. Antes de esta separación,
 * reutilizar los contenedores desde el e2e obligaba a heredar un {@code @SpringBootTest} que
 * habría arrancado un contexto de más.
 *
 * <p>Quien pare un contenedor es responsable de volver a levantarlo: son compartidos.
 */
public final class SharedContainers {

    public static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:17-alpine");

    public static final RabbitMQContainer RABBITMQ = new RabbitMQContainer("rabbitmq:4.3-management-alpine");

    /** Puerto del plugin {@code rabbitmq_prometheus} dentro del contenedor. */
    public static final int RABBITMQ_PROMETHEUS_PORT = 15692;

    static {
        POSTGRES.setPortBindings(List.of(puertoLibre() + ":5432"));
        // El plugin de Prometheus viene activo en la imagen; su puerto no lo expone RabbitMQContainer.
        // Lo lee MetricsContractIT (e2e-tests), que cruza el dashboard con lo que el broker publica.
        RABBITMQ.addExposedPorts(RABBITMQ_PROMETHEUS_PORT);
        // se fijan TODOS los puertos que se usan: si uno quedara dinámico, getMappedPort devolvería
        // el valor cacheado antes del reinicio y apuntaría a la nada
        RABBITMQ.setPortBindings(List.of(
                puertoLibre() + ":5672", puertoLibre() + ":15672", puertoLibre() + ":" + RABBITMQ_PROMETHEUS_PORT));
        POSTGRES.start();
        RABBITMQ.start();
    }

    private SharedContainers() {}

    /**
     * Fuerza el arranque de los contenedores. Tocar cualquiera de las constantes ya dispara el
     * bloque {@code static}; este método existe para poder hacerlo de forma explícita y legible
     * desde un {@code @BeforeAll}.
     */
    public static void ensureStarted() {
        POSTGRES.getJdbcUrl();
    }

    /**
     * URL de una base DISTINTA de la que crea Testcontainers, dentro del mismo contenedor. La
     * necesita el e2e: los servicios no comparten base (invariante 5) ni siquiera bajo test, y
     * levantar un contenedor de Postgres por servicio triplicaría el arranque sin probar nada
     * más.
     */
    public static String jdbcUrlOf(String database) {
        return "jdbc:postgresql://%s:%d/%s".formatted(POSTGRES.getHost(), POSTGRES.getFirstMappedPort(), database);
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
