#!/usr/bin/env bash
# Corrida de carga de la tarea 4.5 (RNF-05, RNF-06, ADR-023).
#
#   tools/k6/run.sh <etiqueta>
#
# Antes: la pila levantada con los cuatro servicios (docker compose -f infra/docker-compose.yml up -d
# --build --wait, desde la 4.6). Este script aborta si hay órdenes sin cerrar, y setup() de
# create-orders.js si Prometheus no ve los cuatro servicios.
#
# Repone el stock de SKU-LOAD, lanza k6 y deja el resumen en tools/k6/results/<fecha>-<etiqueta>.txt
# y .json. Sale con el código de k6: 0 si se cumplieron todos los umbrales.
#
# Variables opcionales, para pruebas de humo: ORDERFLOW_LOAD_RATE, _WARMUP, _DURATION y
# _DRAIN_TIMEOUT (ver create-orders.js); ORDERFLOW_LOAD_STOCK (20000 por defecto, unas tres corridas completas).
set -euo pipefail
# Git Bash en Windows convierte /scripts/... en una ruta de Windows antes de pasársela a docker
export MSYS_NO_PATHCONV=1

etiqueta="${1:?uso: tools/k6/run.sh <etiqueta>}"
# Rutas relativas a la raíz del repo: una absoluta de Git Bash (/c/Users/...) sin convertir no la
# entiende el docker de Windows
cd "$(dirname "$0")/../.."
compose=(docker compose -f infra/docker-compose.yml)
resultados="tools/k6/results"
nombre="$(date -u +%Y%m%dT%H%M%SZ)-$etiqueta"
stock="${ORDERFLOW_LOAD_STOCK:-20000}"

mkdir -p "$resultados"
# k6 escribe el .json con su propio usuario (uid 12345): en Linux necesita permiso en el directorio
chmod a+w "$resultados"

# Esta herramienta lee order_db y escribe inventory_db como superusuario, desde fuera de los servicios
# (ADR-023). Ningún servicio toca la base de otro (invariante 5).
psql_en() {
    "${compose[@]}" exec -T postgres psql -v ON_ERROR_STOP=1 -q -U "${ORDERFLOW_PG_SUPERUSER:-orderflow}" -d "$@"
}

# Sin órdenes abiertas al empezar. Los contadores de Prometheus que mira create-orders.js son del
# proceso: una orden creada antes de arrancar order-service no está entre las "creadas", y si el
# timeout la vence durante la corrida sale como un cierre de más (pasó en la primera prueba de humo).
abiertas="$(psql_en order_db -At -c "SELECT count(*) FROM orders WHERE status NOT IN ('CONFIRMED', 'CANCELLED')")"
if [[ "$abiertas" != "0" ]]; then
    echo "Hay $abiertas órdenes sin cerrar en order_db: espera a que cierren (el timeout de saga vence a los 2 min) y repite" >&2
    exit 3
fi

# Se repone en cada corrida para que todas partan del mismo stock, sin tocar `reserved` ni los SKU de demo
psql_en inventory_db -v stock="$stock" <<'SQL'
INSERT INTO stock_item (sku, available) VALUES ('SKU-LOAD', :stock)
ON CONFLICT (sku) DO UPDATE SET available = EXCLUDED.available, version = stock_item.version + 1;
SQL
echo "SKU-LOAD repuesto a $stock unidades"

# --quiet quita la barra de progreso, que sin terminal llenaría el .txt con una línea por segundo
set +e
"${compose[@]}" run --rm -T k6 run --quiet --summary-mode=full \
    --summary-export="/results/$nombre.json" /scripts/create-orders.js 2>&1 | tee "$resultados/$nombre.txt"
codigo=${PIPESTATUS[0]}
set -e

echo "k6 terminó con código $codigo · resumen en tools/k6/results/$nombre.{txt,json}"
exit "$codigo"
