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
