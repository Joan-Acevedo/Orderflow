-- Devolución del cobro de una orden vencida y lápida para no cobrarla después (tarea 3.7b, ADR-017).
-- Dinero en numeric(12,2), tiempo en timestamptz (invariante 10). La tabla payment no cambia: un
-- cobro devuelto no cambia de desenlace, la devolución es otro hecho.

CREATE TABLE refund (
    id          uuid          PRIMARY KEY,
    -- UNIQUE es la SEGUNDA línea de defensa contra una devolución doble: aunque fallara
    -- processed_message, la base impide devolver dos veces el mismo cobro.
    payment_id  uuid          NOT NULL UNIQUE REFERENCES payment (id),
    amount      numeric(12,2) NOT NULL CHECK (amount >= 0),
    currency    char(3)       NOT NULL,
    refund_code text          NOT NULL,
    reason      text          NOT NULL,
    created_at  timestamptz   NOT NULL DEFAULT now()
);

-- La lápida: la saga de la orden venció y payment no la cobra. Se escribe con cada
-- order.timed_out.v1, haya cobro o no. El cobro la consulta con el cerrojo de la orden tomado.
CREATE TABLE timed_out_order (
    order_id     uuid        PRIMARY KEY,
    timed_out_at timestamptz NOT NULL,
    recorded_at  timestamptz NOT NULL DEFAULT now()
);
