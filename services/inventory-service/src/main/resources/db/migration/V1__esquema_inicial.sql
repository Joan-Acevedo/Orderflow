-- Esquema inicial de inventory-service (docs/PLAN.md §4.5).
-- Cantidades enteras; tiempo en timestamptz (invariante 10).

CREATE TABLE stock_item (
    sku       text   PRIMARY KEY,
    available int    NOT NULL CHECK (available >= 0),
    reserved  int    NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    version   bigint NOT NULL DEFAULT 0
);

-- El CHECK (available >= 0) es la última red: si un bug de concurrencia colara una reserva
-- por encima del stock, la transacción muere en la base en vez de dejar existencias negativas.

CREATE TABLE stock_reservation (
    id          uuid        PRIMARY KEY,
    -- UNIQUE es la SEGUNDA línea de defensa contra duplicados: aunque fallara
    -- processed_message, la base impide una segunda reserva para la misma orden.
    order_id    uuid        NOT NULL UNIQUE,
    status      text        NOT NULL,   -- RESERVED | RELEASED (la liberación llega en 3.6)
    lines       jsonb       NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    released_at timestamptz
);
