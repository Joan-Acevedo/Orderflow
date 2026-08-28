-- DATOS DE DEMO, no de negocio. Sin filas en stock_item cualquier orden termina en
-- OUT_OF_STOCK y `docker compose up` + un POST no demuestra el flujo feliz, que es el
-- entregable del Sprint 2. Los tests NO dependen de estos SKU: insertan los suyos.
INSERT INTO stock_item (sku, available, reserved) VALUES
    ('SKU-001', 100, 0),
    ('SKU-002', 100, 0),
    ('SKU-003', 50,  0),
    ('SKU-004', 10,  0),
    -- stock deliberadamente escaso: es el SKU con el que la demo provoca OUT_OF_STOCK
    ('SKU-SCARCE', 1, 0);
