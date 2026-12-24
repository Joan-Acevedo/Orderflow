-- VERSIÓN INGENUA, a propósito (rama how-i-broke-it/naive-consumer, nunca se mergea).
-- Quita la segunda línea de defensa contra duplicados: el UNIQUE (order_id) de la reserva.
ALTER TABLE stock_reservation DROP CONSTRAINT stock_reservation_order_id_key;
