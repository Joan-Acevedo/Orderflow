-- Idempotencia del POST /orders (RF-06, docs/PLAN.md §4.3): la misma Idempotency-Key
-- devuelve la MISMA respuesta grabada, nunca crea una segunda orden. La PK es la garantía;
-- el fingerprint detecta reuso de clave con otro cuerpo (422).
CREATE TABLE idempotency_key (
    key                 text PRIMARY KEY,
    request_fingerprint text NOT NULL,
    order_id            uuid NOT NULL,
    response_status     int NOT NULL,
    response_body       jsonb NOT NULL,
    created_at          timestamptz NOT NULL DEFAULT now()
);
