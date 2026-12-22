package com.orderflow.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.ResultSet;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * Lo que hacen los gauges del outbox cuando la base no responde (ADR-021): {@code NaN}, no el
 * último valor. Contra Postgres real, en {@link OutboxMetricsIT}.
 */
class OutboxMetricsTest {

    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final OutboxMetrics metricas = new OutboxMetrics(jdbc, meters, Duration.ofHours(1));

    @Test
    void gauges_antesDeLaPrimeraMuestra_valenNaN() {
        // un cero diría "outbox vacío" sin haberlo mirado
        assertThat(pendientes()).isNaN();
        assertThat(lag()).isNaN();
    }

    @Test
    void sample_siLaBaseFalla_dejaLosGaugesEnNaNEnVezDeRepetirLaUltima() throws Exception {
        devuelve(4, 12.5);
        metricas.sample();
        assertThat(pendientes()).isEqualTo(4);

        laBaseNoResponde();
        metricas.sample();

        assertThat(pendientes()).isNaN();
        assertThat(lag()).isNaN();
    }

    @Test
    void sample_cuandoLaBaseVuelve_recuperaElDato() throws Exception {
        laBaseNoResponde();
        metricas.sample();
        assertThat(pendientes()).isNaN();

        devuelve(2, 3.0);
        metricas.sample();

        assertThat(pendientes()).isEqualTo(2);
        assertThat(lag()).isEqualTo(3.0);
    }

    @Test
    void gauges_siLaUltimaMuestraCaducaSinQueLlegueOtra_valenNaN() throws Exception {
        // la consulta sigue colgada esperando conexión o un lock: ni vuelve ni falla
        Duration intervalo = Duration.ofSeconds(5);
        AtomicLong reloj = new AtomicLong();
        SimpleMeterRegistry registro = new SimpleMeterRegistry();
        OutboxMetrics conReloj = new OutboxMetrics(jdbc, registro, intervalo, reloj::get);
        devuelve(4, 12.5);
        conReloj.sample();

        reloj.addAndGet(intervalo
                .multipliedBy(OutboxMetrics.MUESTRAS_PERDIDAS_ANTES_DE_NAN)
                .toNanos());
        assertThat(registro.get(OutboxMetrics.METRIC_PENDING).gauge().value())
                .as("justo en el límite todavía vale")
                .isEqualTo(4);

        reloj.incrementAndGet();
        assertThat(registro.get(OutboxMetrics.METRIC_PENDING).gauge().value()).isNaN();
        assertThat(registro.get(OutboxMetrics.METRIC_LAG).gauge().value()).isNaN();

        conReloj.sample();
        assertThat(registro.get(OutboxMetrics.METRIC_PENDING).gauge().value()).isEqualTo(4);
    }

    @Test
    void constructor_conIntervaloNulo_loRechaza() {
        // scheduleWithFixedDelay con 0 lanzaría al arrancar, con el contexto ya a medio levantar
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new OutboxMetrics(jdbc, new SimpleMeterRegistry(), Duration.ZERO));
    }

    /** Hace que la consulta devuelva esa fila, pasándola por el RowMapper real de la clase. */
    private void devuelve(long pendientes, double lag) throws Exception {
        ResultSet fila = mock(ResultSet.class);
        when(fila.getLong("pendientes")).thenReturn(pendientes);
        when(fila.getDouble("lag")).thenReturn(lag);
        // doAnswer y no when(): re-stubbear con when() ejecuta el stub anterior, que puede lanzar
        doAnswer(invocacion -> invocacion.<RowMapper<?>>getArgument(1).mapRow(fila, 0))
                .when(jdbc)
                .queryForObject(anyString(), ArgumentMatchers.<RowMapper<Object>>any());
    }

    private void laBaseNoResponde() {
        doThrow(new DataAccessResourceFailureException("la base no responde"))
                .when(jdbc)
                .queryForObject(anyString(), ArgumentMatchers.<RowMapper<Object>>any());
    }

    private double pendientes() {
        return meters.get(OutboxMetrics.METRIC_PENDING).gauge().value();
    }

    private double lag() {
        return meters.get(OutboxMetrics.METRIC_LAG).gauge().value();
    }
}
