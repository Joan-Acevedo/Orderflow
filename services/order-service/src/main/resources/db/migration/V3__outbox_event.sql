-- Outbox transaccional (RF-02, docs/PLAN.md §4.1): el evento se escribe aquí en la MISMA
-- transacción que el efecto de negocio y lo publica el OutboxPublisher de common-messaging.
CREATE TABLE outbox_event (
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

-- Índice parcial: solo lo pendiente, que es lo único que consulta el publicador.
CREATE INDEX idx_outbox_pending ON outbox_event (next_attempt_at, created_at)
    WHERE published_at IS NULL;
