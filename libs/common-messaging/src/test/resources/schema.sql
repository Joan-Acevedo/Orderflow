-- DDL del outbox para los IT de la librería (docs/PLAN.md §4.1). En los servicios este
-- esquema vive en su migración Flyway; aquí no hay servicio, así que lo crea spring.sql.init.
CREATE TABLE IF NOT EXISTS outbox_event (
    id              uuid        PRIMARY KEY,
    aggregate_type  text        NOT NULL,
    aggregate_id    text        NOT NULL,
    event_type      text        NOT NULL,
    payload         jsonb       NOT NULL,
    headers         jsonb       NOT NULL DEFAULT '{}',
    created_at      timestamptz NOT NULL DEFAULT now(),
    published_at    timestamptz,
    attempts        int         NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    last_error      text
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox_event (next_attempt_at, created_at)
    WHERE published_at IS NULL;
