-- Esquema de notification-service (tarea 4.4, ADR-022). No publica eventos: no hay outbox_event.

-- Deduplicación del consumidor (RF-06, docs/PLAN.md §4.2). La PK compuesta ES la garantía:
-- la escribe el IdempotentHandler de common-messaging en la misma transacción que el efecto.
-- message_id es text porque el id del sobre CloudEvents es un ULID de 26 caracteres.
CREATE TABLE processed_message (
    consumer_name text        NOT NULL,
    message_id    text        NOT NULL,
    processed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, message_id)
);

-- Soporta la purga por retención (processed_at < now() - 30 days).
CREATE INDEX idx_processed_message_age ON processed_message (processed_at);

-- Un aviso enviado por hito de la orden (RF-13). Se escribe en la misma transacción que la marca de
-- processed_message y ANTES del envío SMTP: si el envío falla, la fila se revierte con todo lo demás.
--
-- El UNIQUE es la segunda capa de deduplicación (docs/PLAN.md §5.2): processed_message frena la misma
-- entrega; esto frena el mismo hecho con otro message_id, también después de la purga de 30 días.
CREATE TABLE sent_notification (
    id                uuid        PRIMARY KEY,
    order_id          uuid        NOT NULL,
    notification_type text        NOT NULL,   -- ORDER_RECEIVED | ORDER_CONFIRMED | ORDER_CANCELLED
    source_message_id text        NOT NULL,   -- el evento que provocó el aviso
    subject           text        NOT NULL,
    sent_at           timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT uq_sent_notification_order_type UNIQUE (order_id, notification_type)
);
