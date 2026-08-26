package com.orderflow.testing;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.awaitility.Awaitility;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Consultas y esperas sobre {@code outbox_event} para los tests de integración. Habla SQL
 * directo a propósito: un test del outbox que use el mismo código que el outbox no prueba nada.
 */
public final class OutboxProbe {

    private final JdbcTemplate jdbc;

    public OutboxProbe(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Total de filas, publicadas o no. Es el conteo estable cuando hay un publicador activo:
     * este solo hace UPDATE, así que {@link #pending()} puede bajar bajo los pies del test.
     */
    public long countAll() {
        return count("SELECT count(*) FROM outbox_event");
    }

    public long pending() {
        return count("SELECT count(*) FROM outbox_event WHERE published_at IS NULL");
    }

    public long published() {
        return count("SELECT count(*) FROM outbox_event WHERE published_at IS NOT NULL");
    }

    public long pendingOf(String aggregateId) {
        Long n = jdbc.queryForObject(
                "SELECT count(*) FROM outbox_event WHERE aggregate_id = ? AND published_at IS NULL",
                Long.class,
                aggregateId);
        return n != null ? n : 0;
    }

    public List<Map<String, Object>> rowsOf(String aggregateId) {
        return jdbc.queryForList(
                "SELECT id, event_type, payload::text AS payload, published_at, attempts, last_error "
                        + "FROM outbox_event WHERE aggregate_id = ? ORDER BY created_at",
                aggregateId);
    }

    /** Espera a que el publicador drene el evento del agregado. Timeout explícito, sin sleeps. */
    public void awaitPublished(String aggregateId, Duration timeout) {
        Awaitility.await("outbox drenado para " + aggregateId)
                .atMost(timeout)
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> org.assertj.core.api.Assertions.assertThat(pendingOf(aggregateId))
                        // el diagnóstico va en el mensaje: un timeout que solo dice "esperaba 0"
                        // obliga a reproducir el fallo para saber por qué no drenó
                        .as("eventos pendientes de %s; filas=%s", aggregateId, rowsOf(aggregateId))
                        .isZero());
    }

    private long count(String sql) {
        Long n = jdbc.queryForObject(sql, Long.class);
        return n != null ? n : 0;
    }
}
