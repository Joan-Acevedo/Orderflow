#!/usr/bin/env bash
# Crea una base de datos y un usuario por servicio (ADR-007: una BD por servicio).
# Lo ejecuta el entrypoint oficial de la imagen de Postgres SOLO en el primer initdb.
# Cada usuario es dueño únicamente de su BD y PUBLIC pierde el CONNECT: un servicio
# no puede ni conectarse a la BD de otro (invariante 5).
set -euo pipefail

create_service_db() {
    local db="$1" user="$2" pass="$3"
    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
        -v db="$db" -v user="$user" -v pass="$pass" <<'SQL'
CREATE USER :"user" WITH PASSWORD :'pass';
CREATE DATABASE :"db" OWNER :"user";
REVOKE CONNECT ON DATABASE :"db" FROM PUBLIC;
SQL
}

create_service_db order_db        order_user        "${ORDER_DB_PASSWORD:?}"
create_service_db inventory_db    inventory_user    "${INVENTORY_DB_PASSWORD:?}"
create_service_db payment_db      payment_user      "${PAYMENT_DB_PASSWORD:?}"
create_service_db notification_db notification_user "${NOTIFICATION_DB_PASSWORD:?}"

echo "init-databases: 4 bases y 4 usuarios creados"
