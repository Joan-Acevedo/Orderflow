package com.orderflow.testing;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;

/**
 * Base de los tests de integración de UN servicio: Postgres y RabbitMQ reales (invariante 6:
 * cero H2).
 *
 * <p>Los contenedores no se declaran aquí, se toman de {@link SharedContainers}: viven una vez
 * por JVM y los comparten todas las clases de test, incluidas las del módulo {@code e2e-tests},
 * que no puede heredar de esta clase porque levanta sus propios contextos. El porqué del
 * arranque manual y de los puertos fijos está documentado allí.
 *
 * <p>{@code @ServiceConnection} sobre los campos de la clase de test cablea las propiedades de
 * conexión solo, sin {@code @DynamicPropertySource} a mano. Las referencias de abajo no son
 * copias: son los mismos contenedores, así que pararlos desde un test de caos afecta a todos —
 * quien pare uno es responsable de volver a levantarlo.
 *
 * <p>El perfil {@code it} acorta los escalones de retry a milisegundos (application-it.yml).
 */
@SpringBootTest
@ActiveProfiles("it")
public abstract class AbstractIntegrationTest {

    @ServiceConnection
    protected static final PostgreSQLContainer<?> POSTGRES = SharedContainers.POSTGRES;

    @ServiceConnection
    protected static final RabbitMQContainer RABBITMQ = SharedContainers.RABBITMQ;
}
