package com.orderflow.payment.infrastructure.persistence;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import com.orderflow.payment.application.TimedOutOrderRepository;

/**
 * La lápida en SQL directo y sin entidad JPA: es una sola fila por orden que no se lee como objeto,
 * y el {@code ON CONFLICT DO NOTHING} dice lo que pasa con un segundo vencimiento mejor que un
 * {@code merge}.
 */
@Repository
public class JdbcTimedOutOrderRepository implements TimedOutOrderRepository {

    private final JdbcTemplate jdbc;

    public JdbcTimedOutOrderRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public void record(UUID orderId, Instant timedOutAt) {
        jdbc.update(
                "INSERT INTO timed_out_order (order_id, timed_out_at) VALUES (?, ?) ON CONFLICT (order_id) DO NOTHING",
                orderId,
                Timestamp.from(timedOutAt));
    }

    @Override
    public boolean isTimedOut(UUID orderId) {
        Boolean existe = jdbc.queryForObject(
                "SELECT EXISTS (SELECT 1 FROM timed_out_order WHERE order_id = ?)", Boolean.class, orderId);
        return Boolean.TRUE.equals(existe);
    }
}
