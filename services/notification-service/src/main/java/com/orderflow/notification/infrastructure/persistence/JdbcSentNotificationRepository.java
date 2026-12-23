package com.orderflow.notification.infrastructure.persistence;

import java.util.UUID;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import com.orderflow.notification.application.SentNotificationRepository;
import com.orderflow.notification.domain.Notification;

/**
 * {@code sent_notification} con SQL plano (ADR-022). El {@code ON CONFLICT} sobre la clave de negocio
 * es la segunda capa de deduplicación: no se consulta antes de insertar, porque entre el
 * {@code SELECT} y el {@code INSERT} cabría otro consumidor.
 */
@Repository
public class JdbcSentNotificationRepository implements SentNotificationRepository {

    private static final String INSERT_IF_ABSENT = """
            INSERT INTO sent_notification (id, order_id, notification_type, source_message_id, subject)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (order_id, notification_type) DO NOTHING
            """;

    private final JdbcTemplate jdbc;

    public JdbcSentNotificationRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public boolean tryRecord(Notification notification, String sourceMessageId) {
        return jdbc.update(
                        INSERT_IF_ABSENT,
                        UUID.randomUUID(),
                        notification.orderId(),
                        notification.type().name(),
                        sourceMessageId,
                        notification.subject())
                == 1;
    }
}
