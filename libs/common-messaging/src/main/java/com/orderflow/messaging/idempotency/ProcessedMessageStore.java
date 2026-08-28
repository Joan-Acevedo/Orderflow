package com.orderflow.messaging.idempotency;

import java.time.Duration;

import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Acceso a {@code processed_message} (docs/PLAN.md §4.2): la tabla que recuerda qué mensajes
 * ya produjeron efecto en este consumidor. La clave primaria compuesta
 * {@code (consumer_name, message_id)} <b>es</b> la garantía de deduplicación; el código de
 * arriba solo la consulta.
 *
 * <p>{@code message_id} es el id del sobre CloudEvents, un ULID de 26 caracteres, y por eso la
 * columna es {@code text} y no {@code uuid}: guardarlo tal cual mantiene la tabla legible
 * frente al log de eventos y evita una conversión que no aporta nada.
 */
public class ProcessedMessageStore {

    private static final String INSERT_IF_ABSENT =
            "INSERT INTO processed_message (consumer_name, message_id) VALUES (?, ?) ON CONFLICT DO NOTHING";

    private final JdbcTemplate jdbc;

    public ProcessedMessageStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Marca el mensaje como procesado. Devuelve {@code true} si la marca es nueva (hay que
     * ejecutar el efecto) y {@code false} si ya estaba (es un duplicado).
     *
     * <p>Con dos entregas simultáneas del mismo mensaje, el segundo {@code INSERT} se bloquea
     * en la fila que el primero aún no ha comiteado y, al liberarse, inserta cero filas: la
     * exclusión la resuelve Postgres, no una comprobación previa en Java —que sería una
     * carrera de libro entre el {@code SELECT} y el {@code INSERT}.
     */
    public boolean tryMark(String consumerName, String messageId) {
        return jdbc.update(INSERT_IF_ABSENT, consumerName, messageId) == 1;
    }

    public boolean isProcessed(String consumerName, String messageId) {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM processed_message WHERE consumer_name = ? AND message_id = ?",
                Integer.class,
                consumerName,
                messageId);
        return n != null && n > 0;
    }

    /**
     * Borra las marcas más antiguas que {@code retention} y devuelve cuántas. La tabla crece
     * con cada mensaje procesado y nada la vacía sola; la retención se fija muy por encima del
     * horizonte en que el broker puede reentregar algo (docs/PLAN.md §4.2: 30 días).
     */
    public int purgeOlderThan(Duration retention) {
        return jdbc.update(
                "DELETE FROM processed_message WHERE processed_at < now() - make_interval(secs => ?)",
                (double) retention.toSeconds());
    }
}
