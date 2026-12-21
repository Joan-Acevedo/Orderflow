-- Cerrojo de ShedLock para los jobs programados (RF-11, ADR-016). Lo usa el barrido del timeout de
-- saga para que, con varias réplicas, solo una barra a la vez. Es la tabla que espera
-- JdbcTemplateLockProvider, con una diferencia: el DDL de ShedLock usa timestamp sin zona y aquí
-- es timestamptz (invariante 10).
--
-- Funciona porque el proveedor se configura con la hora de la JVM: el driver envía cada instante
-- con su desplazamiento y timestamptz lo guarda exacto. Con usingDbTime() escribiría
-- timezone('utc', now()), un timestamp sin zona que aquí se leería en la zona de cada sesión.
CREATE TABLE shedlock (
    name       varchar(64)  PRIMARY KEY,
    lock_until timestamptz  NOT NULL,
    locked_at  timestamptz  NOT NULL,
    locked_by  varchar(255) NOT NULL
);
