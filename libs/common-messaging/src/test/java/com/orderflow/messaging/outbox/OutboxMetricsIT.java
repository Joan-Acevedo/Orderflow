package com.orderflow.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.UUID;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestConstructor;

import com.orderflow.testing.AbstractIntegrationTest;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * RNF-08, ADR-021: los gauges del outbox cuentan lo que falta por publicar y la antigüedad del más
 * viejo, medidos contra un Postgres real. Lo que pasa cuando la base no responde, en {@link
 * OutboxMetricsTest}.
 *
 * <p>Las filas se escriben con {@code next_attempt_at} un día en el futuro. Así ningún publicador de
 * otro contexto cacheado las toma: el gauge las cuenta por estar sin publicar, no por estar listas.
 */
@SpringBootTest(
        properties = {
            "spring.sql.init.mode=always",
            "spring.rabbitmq.publisher-confirm-type=simple",
            "orderflow.outbox.publisher.enabled=false"
        })
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class OutboxMetricsIT extends AbstractIntegrationTest {

    private final JdbcTemplate jdbc;
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private OutboxMetrics metricas;

    OutboxMetricsIT(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @BeforeEach
    void outboxVacio() {
        jdbc.update("DELETE FROM outbox_event");
        // Un intervalo largo: los tests muestrean a mano, salvo el que prueba el hilo
        metricas = new OutboxMetrics(jdbc, meters, Duration.ofHours(1));
    }

    @AfterEach
    void pararElHilo() {
        metricas.stop();
    }

    @Test
    void sample_sinPendientes_daCeroEnLosDos() {
        metricas.sample();

        assertThat(pendientes()).isZero();
        assertThat(lag()).isZero();
    }

    @Test
    void sample_conPendientes_cuentaLosSinPublicarYMideElMasViejo() {
        filaPendienteDesde(Duration.ofSeconds(90));
        filaPendienteDesde(Duration.ofSeconds(30));
        filaPendienteDesde(Duration.ZERO);
        // Publicada hace rato y mucho más vieja: si contara, el lag sería de 10 minutos
        filaPublicadaDesde(Duration.ofMinutes(10));

        metricas.sample();

        assertThat(pendientes()).isEqualTo(3);
        // El lag es el de la más vieja de las pendientes, medido con el reloj de Postgres
        assertThat(lag()).isBetween(90.0, 120.0);
    }

    @Test
    void sample_cuandoSePublicaTodo_vuelveACero() {
        filaPendienteDesde(Duration.ofSeconds(90));
        metricas.sample();
        assertThat(pendientes()).isEqualTo(1);

        jdbc.update("UPDATE outbox_event SET published_at = now()");
        metricas.sample();

        assertThat(pendientes()).isZero();
        assertThat(lag()).isZero();
    }

    @Test
    void start_sinLlamarASample_elHiloMuestreaPorSuCuenta() {
        SimpleMeterRegistry registro = new SimpleMeterRegistry();
        OutboxMetrics conHilo = new OutboxMetrics(jdbc, registro, Duration.ofMillis(100));
        try {
            conHilo.start();
            filaPendienteDesde(Duration.ofSeconds(5));

            // Nadie llama a sample(): solo el hilo puede haber visto la fila
            Awaitility.await("el hilo de métricas ve la fila pendiente")
                    .atMost(Duration.ofSeconds(10))
                    .pollInterval(Duration.ofMillis(50))
                    .until(() ->
                            registro.get(OutboxMetrics.METRIC_PENDING).gauge().value() == 1);
        } finally {
            conHilo.stop();
        }
    }

    private void filaPendienteDesde(Duration antiguedad) {
        jdbc.update(
                "INSERT INTO outbox_event (id, aggregate_type, aggregate_id, event_type, payload, created_at,"
                        + " next_attempt_at) VALUES (?, 'order', ?, 'test.metrics.v1', '{}',"
                        + " now() - make_interval(secs => ?), now() + interval '1 day')",
                UUID.randomUUID(),
                UUID.randomUUID().toString(),
                antiguedad.toSeconds());
    }

    private void filaPublicadaDesde(Duration antiguedad) {
        jdbc.update(
                "INSERT INTO outbox_event (id, aggregate_type, aggregate_id, event_type, payload, created_at,"
                        + " published_at) VALUES (?, 'order', ?, 'test.metrics.v1', '{}',"
                        + " now() - make_interval(secs => ?), now())",
                UUID.randomUUID(),
                UUID.randomUUID().toString(),
                antiguedad.toSeconds());
    }

    private double pendientes() {
        return meters.get(OutboxMetrics.METRIC_PENDING).gauge().value();
    }

    private double lag() {
        return meters.get(OutboxMetrics.METRIC_LAG).gauge().value();
    }
}
