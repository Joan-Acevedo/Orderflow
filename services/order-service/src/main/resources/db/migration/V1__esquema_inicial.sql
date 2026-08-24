-- Esquema inicial de order-service: agregado orders + timeline (docs/PLAN.md §4.3).
-- Dinero numeric(12,2), tiempo timestamptz, estados como text (invariante 10).

CREATE TABLE orders (
    id                uuid PRIMARY KEY,
    customer_id       uuid NOT NULL,
    status            text NOT NULL,
    total_amount      numeric(12,2) NOT NULL,
    currency          char(3) NOT NULL,
    correlation_id    text NOT NULL,
    version           bigint NOT NULL DEFAULT 0,
    created_at        timestamptz NOT NULL DEFAULT now(),
    status_changed_at timestamptz NOT NULL DEFAULT now()
);

-- Soporta el job de timeout de saga: solo indexa lo no terminal, que es lo que se busca.
CREATE INDEX idx_orders_stuck ON orders (status, status_changed_at)
    WHERE status NOT IN ('CONFIRMED','CANCELLED');

CREATE TABLE order_line (
    id         uuid PRIMARY KEY,
    order_id   uuid NOT NULL REFERENCES orders(id),
    sku        text NOT NULL,
    qty        int NOT NULL CHECK (qty > 0),
    unit_price numeric(12,2) NOT NULL
);

CREATE INDEX idx_order_line_order ON order_line (order_id);

-- Timeline consultable de la orden (RF-12; lo escribe el consumidor de saga en el Sprint 2).
CREATE TABLE order_event_log (
    id          bigserial PRIMARY KEY,
    order_id    uuid NOT NULL,
    event_type  text NOT NULL,
    from_status text,
    to_status   text,
    payload     jsonb,
    occurred_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX idx_order_event_log_order ON order_event_log (order_id, occurred_at);
