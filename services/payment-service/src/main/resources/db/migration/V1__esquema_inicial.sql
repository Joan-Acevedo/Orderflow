-- Esquema inicial de payment-service (docs/PLAN.md §2.2).
-- Dinero en numeric(12,2), tiempo en timestamptz (invariante 10).

CREATE TABLE payment (
    id                 uuid          PRIMARY KEY,
    -- UNIQUE es la SEGUNDA línea de defensa contra duplicados: aunque fallara
    -- processed_message, la base impide cobrar dos veces la misma orden.
    order_id           uuid          NOT NULL UNIQUE,
    amount             numeric(12,2) NOT NULL CHECK (amount >= 0),
    currency           char(3)       NOT NULL,
    status             text          NOT NULL,   -- SUCCEEDED | FAILED
    -- Solo una de las dos columnas tiene valor, según el desenlace.
    authorization_code text,
    failure_reason     text,
    created_at         timestamptz   NOT NULL DEFAULT now()
);

-- Un intento no puede estar autorizado y fallido a la vez, ni quedarse sin ninguno de los dos.
ALTER TABLE payment ADD CONSTRAINT payment_desenlace_coherente CHECK (
    (status = 'SUCCEEDED' AND authorization_code IS NOT NULL AND failure_reason IS NULL)
 OR (status = 'FAILED'    AND failure_reason     IS NOT NULL AND authorization_code IS NULL)
);
