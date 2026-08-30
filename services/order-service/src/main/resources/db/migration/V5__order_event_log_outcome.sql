-- El timeline (RF-12) tiene que distinguir dos cosas que docs/PLAN.md §4.4 exige registrar
-- pero que el DDL original no sabía separar:
--   APPLIED             el evento movió la orden de from_status a to_status
--   IGNORED_OUT_OF_ORDER el evento llegó fuera de orden; se registró y se hizo ack, sin mover nada
--
-- Sin esta columna, un evento ignorado y uno aplicado solo se distinguirían por que el segundo
-- tiene to_status; un NULL no dice POR QUÉ, y "tolera el desorden" es justo la garantía que
-- este proyecto vende. Las filas existentes son todas aplicadas: la tabla se estrena aquí.
ALTER TABLE order_event_log ADD COLUMN outcome text NOT NULL DEFAULT 'APPLIED';

-- El DEFAULT era solo para las filas ya existentes; a partir de ahora se escribe siempre
-- explícito, para que añadir un tercer desenlace no herede 'APPLIED' por descuido.
ALTER TABLE order_event_log ALTER COLUMN outcome DROP DEFAULT;
