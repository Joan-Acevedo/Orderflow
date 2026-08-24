package com.orderflow.order.infrastructure.persistence;

import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/** Acceso JDBC a idempotency_key. La PK de la tabla es la garantía contra la carrera. */
@Repository
public class IdempotencyKeyRepository {

    /** Respuesta grabada que se re-emite tal cual ante la misma clave. */
    public record StoredResponse(String fingerprint, UUID orderId, int status, String bodyJson) {}

    private final JdbcTemplate jdbc;

    public IdempotencyKeyRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<StoredResponse> find(String key) {
        return jdbc
                .query(
                        "SELECT request_fingerprint, order_id, response_status, response_body "
                                + "FROM idempotency_key WHERE key = ?",
                        (rs, i) -> new StoredResponse(
                                rs.getString("request_fingerprint"),
                                rs.getObject("order_id", UUID.class),
                                rs.getInt("response_status"),
                                rs.getString("response_body")),
                        key)
                .stream()
                .findFirst();
    }

    /**
     * Graba la clave y devuelve el cuerpo COMO LO NORMALIZÓ jsonb: esa forma es la que se
     * responde siempre, así el replay es byte a byte igual a la primera respuesta.
     * Lanza DuplicateKeyException si otra petición grabó la clave primero.
     */
    public String insert(String key, String fingerprint, UUID orderId, int status, String bodyJson) {
        return jdbc.queryForObject(
                "INSERT INTO idempotency_key (key, request_fingerprint, order_id, response_status, response_body) "
                        + "VALUES (?, ?, ?, ?, ?::jsonb) RETURNING response_body::text",
                String.class,
                key,
                fingerprint,
                orderId,
                status,
                bodyJson);
    }
}
