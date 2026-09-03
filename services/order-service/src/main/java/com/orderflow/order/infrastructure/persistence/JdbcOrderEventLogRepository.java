package com.orderflow.order.infrastructure.persistence;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import com.orderflow.order.application.OrderEventLogRepository;
import com.orderflow.order.application.OrderTimelineEntry;
import com.orderflow.order.application.SagaEventOutcome;
import com.orderflow.order.domain.OrderStatus;

/**
 * Adaptador del registro de eventos. Habla SQL directo y no JPA a propósito: la tabla es un log
 * al que solo se añade —no hay entidad que gestionar, ni ciclo de vida, ni dirty checking que
 * aporte nada— y el {@code payload} es {@code jsonb} que ya llega serializado.
 */
@Repository
public class JdbcOrderEventLogRepository implements OrderEventLogRepository {

    private final JdbcTemplate jdbc;

    public JdbcOrderEventLogRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public void append(OrderTimelineEntry entry, UUID orderId) {
        jdbc.update(
                "INSERT INTO order_event_log "
                        + "(order_id, event_type, from_status, to_status, outcome, payload, occurred_at) "
                        + "VALUES (?, ?, ?, ?, ?, ?::jsonb, ?)",
                orderId,
                entry.eventType(),
                nombreDe(entry.fromStatus()),
                nombreDe(entry.toStatus()),
                entry.outcome().name(),
                entry.payloadJson(),
                java.sql.Timestamp.from(entry.occurredAt()));
    }

    @Override
    public List<OrderTimelineEntry> findByOrderId(UUID orderId) {
        return jdbc.query(
                "SELECT event_type, from_status, to_status, outcome, payload::text AS payload, occurred_at "
                        + "FROM order_event_log WHERE order_id = ? ORDER BY occurred_at, id",
                JdbcOrderEventLogRepository::mapear,
                orderId);
    }

    private static OrderTimelineEntry mapear(ResultSet rs, int fila) throws SQLException {
        return new OrderTimelineEntry(
                rs.getString("event_type"),
                estadoDe(rs.getString("from_status")),
                estadoDe(rs.getString("to_status")),
                SagaEventOutcome.valueOf(rs.getString("outcome")),
                rs.getTimestamp("occurred_at").toInstant(),
                rs.getString("payload"));
    }

    private static String nombreDe(OrderStatus status) {
        return status != null ? status.name() : null;
    }

    private static OrderStatus estadoDe(String nombre) {
        return nombre != null ? OrderStatus.valueOf(nombre) : null;
    }
}
