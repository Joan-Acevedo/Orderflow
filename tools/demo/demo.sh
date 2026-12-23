#!/usr/bin/env bash
# Demo de OrderFlow contra las imágenes reales de los servicios (tarea 4.6, ADR-024).
#
#   tools/demo/demo.sh
#
# Levanta la pila con `docker compose up -d --wait`, que construye las imágenes que falten. Tras
# cambiar código, reconstrúyelas antes: docker compose -f infra/docker-compose.yml up -d --build --wait
#
# Recorre cuatro flujos y comprueba que cada uno llega a su desenlace dentro de su plazo:
#
#   1. Feliz: la orden llega a CONFIRMED, y repetir el POST con la misma Idempotency-Key no crea otra.
#   2. Tarjeta rechazada (importe en .13): compensación, CANCELLED(CARD_DECLINED) y el stock vuelve.
#   3. Mensaje envenenado: un JSON roto va a la DLQ al primer intento, sin pasar por los escalones.
#
# Cada corrida deja su mensaje envenenado en dos DLQ, que no tienen consumidor (ADR-012). La alerta
# DeadLetterQueueBacklog salta a partir de la 11.ª corrida; `docker compose down -v` las vacía.
#
# Sale con 0 si todos llegan, con 1 si alguno no, y con 2 si la pila no levanta. También es el smoke
# test del empaquetado: configuración por entorno, capas del jar y arranque sin root.
#
# Habla con la API de order-service y con la de Mailpit, y lee la base con psql dentro del contenedor
# de Postgres, como tools/k6/run.sh (ADR-023). Sin jq: Git Bash no lo trae.
#
# Variables opcionales, las mismas del compose: ORDERFLOW_ORDER_PORT, ORDERFLOW_MAILPIT_UI_PORT,
# ORDERFLOW_JAEGER_UI_PORT, ORDERFLOW_GRAFANA_PORT, ORDERFLOW_RABBITMQ_MGMT_PORT y
# ORDERFLOW_PG_SUPERUSER. NO_COLOR quita los colores, que tampoco salen sin terminal.
#
# ORDERFLOW_DEMO_SKIP_UP=1 usa la pila como está, sin `up`: solo comprueba que order-service
# responde. Sirve con un servicio arrancado desde el IDE (con `up`, su contenedor volvería y chocaría
# en el puerto) y para ver fallar la demo con un servicio en pausa (`docker compose pause`).
set -euo pipefail
# Git Bash en Windows convierte las rutas que empiezan por / antes de pasárselas a docker
export MSYS_NO_PATHCONV=1

cd "$(dirname "$0")/../.."
compose=(docker compose -f infra/docker-compose.yml)
API="http://localhost:${ORDERFLOW_ORDER_PORT:-8181}"
MAILPIT="http://localhost:${ORDERFLOW_MAILPIT_UI_PORT:-8025}"
JAEGER="http://localhost:${ORDERFLOW_JAEGER_UI_PORT:-16686}"
GRAFANA="http://localhost:${ORDERFLOW_GRAFANA_PORT:-3000}"
RABBIT_UI="http://localhost:${ORDERFLOW_RABBITMQ_MGMT_PORT:-15672}"
RABBIT_CREDENCIALES="${ORDERFLOW_RABBITMQ_USER:-orderflow}:${ORDERFLOW_RABBITMQ_PASS:-orderflow-local}"
# Las claves de idempotencia y los ids de mensaje llevan la corrida: dos corridas no chocan
CORRIDA="$(date -u +%Y%m%dT%H%M%SZ)-$RANDOM"
CLIENTE="c0ffee00-0000-4000-8000-000000000001"

if [[ -t 1 && -z ${NO_COLOR:-} ]]; then
    NEGRITA=$'\e[1m' VERDE=$'\e[32m' ROJO=$'\e[31m' GRIS=$'\e[90m' NORMAL=$'\e[0m'
else
    NEGRITA='' VERDE='' ROJO='' GRIS='' NORMAL=''
fi

# --- salida ---------------------------------------------------------------------------------------

titulo() { printf '\n%s━━ %s%s\n' "$NEGRITA" "$1" "$NORMAL"; }
paso() { printf '  %s→%s %s\n' "$GRIS" "$NORMAL" "$1"; }
detalle() { printf '      %s%s%s\n' "$GRIS" "$1" "$NORMAL"; }
ok() { printf '  %s✓%s %s\n' "$VERDE" "$NORMAL" "$1"; }
# Devuelve 1: dentro de un flujo (que corre con set -e), `condición || ko "…"` lo termina ahí
ko() {
    printf '  %s✗ %s%s\n' "$ROJO" "$1" "$NORMAL"
    return 1
}

# --- HTTP y JSON ----------------------------------------------------------------------------------

# pedir MÉTODO URL [JSON] [CABECERA...]: deja la respuesta en CUERPO y el código HTTP en CODIGO
# (000 si no hubo respuesta). Se llama directamente, no en $( ), para que las dos variables lleguen.
pedir() {
    local metodo=$1 url=$2 datos=${3:-}
    shift $(($# < 3 ? $# : 3))
    local args=(-sS --max-time 10 -X "$metodo" -w $'\n%{http_code}')
    if [[ -n $datos ]]; then
        args+=(-H 'Content-Type: application/json' --data "$datos")
    fi
    local cabecera
    for cabecera in "$@"; do
        args+=(-H "$cabecera")
    done
    local salida
    if ! salida="$(curl "${args[@]}" "$url" 2>&1)"; then
        CUERPO="$salida" CODIGO=000
        return 0
    fi
    CUERPO="${salida%$'\n'*}"
    CODIGO="${salida##*$'\n'}"
}

# campo JSON NOMBRE: el primer valor de texto de ese campo. Admite espacios alrededor de los dos
# puntos: el POST devuelve la respuesta tal como la guardó Postgres (jsonb), que los lleva.
campo() {
    local patron="\"$2\"[[:space:]]*:[[:space:]]*\"([^\"]*)\""
    if [[ $1 =~ $patron ]]; then
        printf '%s' "${BASH_REMATCH[1]}"
    fi
}

# campo_num JSON NOMBRE: igual, para un valor numérico
campo_num() {
    local patron="\"$2\"[[:space:]]*:[[:space:]]*([0-9]+)"
    if [[ $1 =~ $patron ]]; then
        printf '%s' "${BASH_REMATCH[1]}"
    fi
}

ahora_ms() { date +%s%3N; }

# --- la orden -------------------------------------------------------------------------------------

# crear_orden SKU QTY PRECIO CLAVE: POST de una línea. Deja el id en ORDEN y el estado en ESTADO.
crear_orden() {
    local cuerpo
    cuerpo="$(printf '{"customerId":"%s","currency":"EUR","lines":[{"sku":"%s","qty":%s,"unitPrice":%s}]}' \
        "$CLIENTE" "$1" "$2" "$3")"
    pedir POST "$API/api/v1/orders" "$cuerpo" "Idempotency-Key: $4"
    [[ $CODIGO == 201 ]] || ko "POST /api/v1/orders respondió $CODIGO: ${CUERPO:0:300}"
    ORDEN="$(campo "$CUERPO" id)"
    ESTADO="$(campo "$CUERPO" status)"
    [[ -n $ORDEN ]] || ko "la respuesta del POST no trae id: ${CUERPO:0:300}"
}

# esperar_estado ID ESTADO PLAZO_S: sondea la orden cada 0,5 s. Deja en ESPERA_MS lo que tardó.
esperar_estado() {
    local id=$1 esperado=$2 plazo_ms=$(($3 * 1000)) inicio estado=''
    inicio="$(ahora_ms)"
    while (($(ahora_ms) - inicio < plazo_ms)); do
        pedir GET "$API/api/v1/orders/$id"
        estado="$(campo "$CUERPO" status)"
        if [[ $estado == "$esperado" ]]; then
            ESPERA_MS=$(($(ahora_ms) - inicio))
            return 0
        fi
        sleep 0.5
    done
    ko "la orden no llegó a $esperado en $3 s: se quedó en ${estado:-? (HTTP $CODIGO)}"
}

# timeline ID: imprime una línea por evento de la saga y deja el JSON entero en TIMELINE
timeline() {
    pedir GET "$API/api/v1/orders/$1/events"
    [[ $CODIGO == 200 ]] || ko "GET /api/v1/orders/$1/events respondió $CODIGO"
    TIMELINE="$CUERPO"
    # Jackson escribe los componentes del record en el orden en que se declaran (OrderEventResponse)
    local patron='"eventType":"([^"]*)","fromStatus":("[^"]*"|null),"toStatus":("[^"]*"|null),"outcome":"([^"]*)"'
    local resto="$CUERPO" de a
    while [[ $resto =~ $patron ]]; do
        de="${BASH_REMATCH[2]//\"/}"
        a="${BASH_REMATCH[3]//\"/}"
        detalle "$(printf '%-24s %s → %s  (%s)' "${BASH_REMATCH[1]}" "$de" "$a" "${BASH_REMATCH[4]}")"
        resto="${resto#*"${BASH_REMATCH[0]}"}"
    done
}

# esperar_emails ID N PLAZO_S: notification-service manda un email por hito, con el id en el asunto
esperar_emails() {
    local id=$1 n=$2 plazo_ms=$(($3 * 1000)) inicio vistos=0
    inicio="$(ahora_ms)"
    while (($(ahora_ms) - inicio < plazo_ms)); do
        pedir GET "$MAILPIT/api/v1/search?query=$id"
        vistos="$(campo_num "$CUERPO" messages_count)"
        if [[ ${vistos:-0} -ge $n ]]; then
            return 0
        fi
        sleep 0.5
    done
    ko "Mailpit tiene ${vistos:-0} emails de la orden en $3 s; se esperaban $n"
}

# psql_en BASE SQL: una consulta como superusuario, dentro del contenedor de Postgres. Es una
# herramienta de fuera de los servicios, como run.sh de k6 (ADR-023): ningún servicio lee la base de
# otro (invariante 5).
psql_en() {
    "${compose[@]}" exec -T postgres psql -v ON_ERROR_STOP=1 -qAt \
        -U "${ORDERFLOW_PG_SUPERUSER:-orderflow}" -d "$1" -c "$2"
}

stock_de() {
    psql_en inventory_db "SELECT 'available=' || available || ' reserved=' || reserved FROM stock_item WHERE sku = '$1'"
}

# esperar_en_dlq COLA MESSAGE_ID PLAZO_S: sondea el peek de order-service (no consume). Deja en MUERTO
# la entrada de ese mensaje. Mira los 100 primeros: tras más de 100 corridas sin `down -v`, el de
# esta corrida ya no está entre ellos.
esperar_en_dlq() {
    local cola=$1 id=$2 plazo_ms=$(($3 * 1000)) inicio
    inicio="$(ahora_ms)"
    while (($(ahora_ms) - inicio < plazo_ms)); do
        pedir GET "$API/api/v1/admin/dlq/$cola?limit=100"
        if [[ $CODIGO == 200 && $CUERPO == *"\"messageId\":\"$id\""* ]]; then
            MUERTO="${CUERPO#*\"messageId\":\"$id\"}"
            MUERTO="${MUERTO%%\"messageId\"*}"
            return 0
        fi
        sleep 0.5
    done
    ko "el mensaje $id no llegó a $cola en $3 s (último peek: HTTP $CODIGO)"
}

# enlace_jaeger: la búsqueda de la traza de la saga por su correlationid, que viaja en cada evento
enlace_jaeger() {
    local correlacion
    correlacion="$(campo "$TIMELINE" correlationid)"
    if [[ -n $correlacion ]]; then
        detalle "traza: $JAEGER/search?service=order-service&tags=%7B%22orderflow.correlation_id%22%3A%22$correlacion%22%7D"
    fi
}

# --- flujos ---------------------------------------------------------------------------------------

flujo_feliz() {
    local clave="demo-feliz-$CORRIDA" primera
    paso "POST /api/v1/orders · SKU-001 × 1 a 25.00 · Idempotency-Key $clave"
    crear_orden SKU-001 1 25.00 "$clave"
    primera="$ORDEN"
    ok "201 · orden $ORDEN en $ESTADO"

    paso "El mismo POST otra vez, con la misma clave"
    crear_orden SKU-001 1 25.00 "$clave"
    [[ $ORDEN == "$primera" ]] || ko "la repetición creó otra orden: $ORDEN"
    ok "la misma orden: la clave de idempotencia no crea una segunda (RF-06)"

    paso "La saga cruza inventory y payment por RabbitMQ (plazo 30 s)"
    esperar_estado "$primera" CONFIRMED 30
    ok "CONFIRMED en $ESPERA_MS ms"
    timeline "$primera"

    paso "notification-service avisa por email (Mailpit)"
    esperar_emails "$primera" 2 15
    ok "2 emails: received y confirmed"
    enlace_jaeger
}

flujo_tarjeta_rechazada() {
    local antes despues motivo='"reason"[[:space:]]*:[[:space:]]*"CARD_DECLINED"'
    antes="$(stock_de SKU-002)"
    [[ -n $antes ]] || ko "SKU-002 no está en inventory_db: lo siembra V4__seed_stock_demo.sql"
    paso "Stock de SKU-002 antes: $antes"
    paso "POST /api/v1/orders · SKU-002 × 1 a 19.13 · el simulador rechaza los importes en .13"
    crear_orden SKU-002 1 19.13 "demo-rechazo-$CORRIDA"
    ok "201 · orden $ORDEN en $ESTADO"

    paso "inventory reserva, payment rechaza, inventory devuelve el stock (plazo 30 s)"
    esperar_estado "$ORDEN" CANCELLED 30
    ok "CANCELLED en $ESPERA_MS ms"
    timeline "$ORDEN"
    [[ $TIMELINE == *'"eventType":"payment.failed.v1"'* ]] || ko "el timeline no tiene payment.failed.v1"
    [[ $TIMELINE == *'"eventType":"inventory.released.v1"'* ]] ||
        ko "el timeline no tiene inventory.released.v1: no hubo compensación"
    [[ $TIMELINE =~ $motivo ]] || ko "el timeline no trae el motivo CARD_DECLINED"
    ok "compensada: CARD_DECLINED y la reserva liberada (inventory.released.v1)"

    despues="$(stock_de SKU-002)"
    [[ $despues == "$antes" ]] || ko "el stock de SKU-002 no volvió: antes $antes, después $despues"
    ok "Stock de SKU-002 después: $despues, el mismo de antes"
    esperar_emails "$ORDEN" 2 15
    ok "2 emails: received y cancelled"
    enlace_jaeger
}

flujo_envenenado() {
    local id="demo-veneno-$CORRIDA" cortado mensaje autorizacion cola razon reintentos clase
    # Un sobre cortado a la mitad, con tipo y message_id correctos: lo único roto es el JSON. Es el
    # mismo mensaje que PoisonMessageChaosIT
    cortado='{"specversion":"1.0","id":"'"$id"'","type":"inventory.reserved.v1","data":{"orderId":'
    mensaje="$(printf '{"routing_key":"inventory.reserved.v1","payload":"%s","payload_encoding":"string","properties":{"message_id":"%s","type":"inventory.reserved.v1","content_type":"application/json","delivery_mode":2}}' \
        "${cortado//\"/\\\"}" "$id")"
    autorizacion="Authorization: Basic $(printf '%s' "$RABBIT_CREDENCIALES" | base64)"

    paso "Publica en orderflow.events un inventory.reserved.v1 con el JSON cortado (API de management)"
    detalle "${cortado}"
    pedir POST "$RABBIT_UI/api/exchanges/%2F/orderflow.events/publish" "$mensaje" "$autorizacion"
    [[ $CODIGO == 200 && $CUERPO == *'"routed":true'* ]] ||
        ko "RabbitMQ no enrutó el mensaje (HTTP $CODIGO): ${CUERPO:0:200}"
    ok "enrutado a las dos colas que escuchan ese tipo: la de payment y la de la saga"

    for cola in q.payment.inventory-reserved.dlq q.order.saga.dlq; do
        paso "GET /api/v1/admin/dlq/$cola (peek, no consume)"
        esperar_en_dlq "$cola" "$id" 30
        razon="$(campo "$MUERTO" deathReason)"
        reintentos="$(campo_num "$MUERTO" x-retry-count)"
        clase="$(campo "$MUERTO" x-exception-class)"
        [[ $razon == permanent ]] || ko "deathReason es '$razon'; un JSON roto es permanente (invariante 8)"
        [[ $reintentos == 0 ]] || ko "x-retry-count es '$reintentos': se reintentó un JSON roto (invariante 8)"
        [[ $clase == com.fasterxml.jackson* ]] || ko "la causa raíz es '$clase', no el error de Jackson"
        ok "en la DLQ al primer intento: deathReason=$razon, x-retry-count=$reintentos"
        detalle "causa raíz: $clase"
    done
}

# --- pila y resumen -------------------------------------------------------------------------------

preparar_pila() {
    if [[ -n ${ORDERFLOW_DEMO_SKIP_UP:-} ]]; then
        paso "ORDERFLOW_DEMO_SKIP_UP: la pila se usa como está"
        pedir GET "$API/actuator/health"
        if [[ $CODIGO != 200 ]]; then
            ko "order-service no responde sano en $API (HTTP $CODIGO)" || true
            exit 2
        fi
        ok "order-service responde en $API"
        return 0
    fi
    local log
    log="$(mktemp)"
    paso "docker compose up -d --wait"
    if ! "${compose[@]}" up -d --wait >"$log" 2>&1; then
        tail -n 20 "$log"
        rm -f "$log"
        ko "la pila no levanta: revisa 'docker compose -f infra/docker-compose.yml ps'" || true
        exit 2
    fi
    rm -f "$log"
    ok "pila sana: 4 servicios con su imagen, RabbitMQ, Postgres, Jaeger, Prometheus, Grafana y Mailpit"
}

FLUJOS=(flujo_feliz flujo_tarjeta_rechazada flujo_envenenado)
NOMBRES=("Flujo feliz" "Tarjeta rechazada: compensación" "Mensaje envenenado: DLQ al primer intento")

main() {
    titulo "OrderFlow · demo contra las imágenes reales"
    preparar_pila

    local total=${#FLUJOS[@]} fallos=0 i rc
    local resumen=()
    for i in "${!FLUJOS[@]}"; do
        titulo "$((i + 1))/$total · ${NOMBRES[i]}"
        # Cada flujo en su subshell con set -e: el primer fallo lo termina sin parar la demo. No va
        # en un `if` ni tras `||`, porque ahí bash ignora set -e dentro de la función.
        set +e
        (
            set -e
            "${FLUJOS[i]}"
        )
        rc=$?
        set -e
        # 130: el flujo atrapó un Ctrl-C y ya dejó la pila como estaba
        if ((rc == 130)); then
            exit 130
        fi
        if ((rc == 0)); then
            resumen+=("${VERDE}✓${NORMAL} ${NOMBRES[i]}")
        else
            resumen+=("${ROJO}✗ ${NOMBRES[i]}${NORMAL}")
            fallos=$((fallos + 1))
        fi
    done

    titulo "Resumen"
    printf '  %s\n' "${resumen[@]}"
    printf '\n'
    detalle "Jaeger      $JAEGER"
    detalle "Grafana     $GRAFANA"
    detalle "Mailpit     $MAILPIT"
    detalle "RabbitMQ    $RABBIT_UI"
    if ((fallos > 0)); then
        exit 1
    fi
}

main "$@"
