// Carga de la tarea 4.5 (RNF-05, RNF-06, ADR-023): 500 órdenes por minuto sostenidas durante 10 min,
// en modelo abierto, y la corrida solo pasa si la saga se pone al día.
//
//   tools/k6/run.sh <etiqueta>          (repone el stock de SKU-LOAD y lanza este script)
//
// Variables (los defaults son la corrida del informe; cambiarlas es para pruebas de humo, y setup()
// escribe la configuración efectiva al principio del resumen):
//   ORDERFLOW_BASE_URL                       order-service      (http://host.docker.internal:8181)
//   ORDERFLOW_PROMETHEUS_URL                 Prometheus         (http://prometheus:9090)
//   ORDERFLOW_LOAD_RATE                      órdenes por minuto (500)
//   ORDERFLOW_LOAD_WARMUP / _DURATION        calentamiento y fase sostenida (1m / 10m)
//   ORDERFLOW_LOAD_DRAIN_TIMEOUT             espera máxima a que la saga cierre tras el último POST (3m)
// Los umbrales no se configuran: una corrida que los afloja ya no mide RNF-05 ni RNF-06.
import http from 'k6/http';
import { check, sleep } from 'k6';
import exec from 'k6/execution';
import { Counter, Gauge } from 'k6/metrics';

import { sampleTime, scalar, scalarOrZero } from './prometheus.js';

const BASE_URL = __ENV.ORDERFLOW_BASE_URL || 'http://host.docker.internal:8181';
// Con prefijo: un RATE o un DURATION que el shell tuviera para otra cosa cambiaría la corrida sin dejar rastro
const RATE = Number(__ENV.ORDERFLOW_LOAD_RATE || 500);
const WARMUP = __ENV.ORDERFLOW_LOAD_WARMUP || '1m';
const DURATION = __ENV.ORDERFLOW_LOAD_DURATION || '10m';
const DRAIN_TIMEOUT_S = seconds(__ENV.ORDERFLOW_LOAD_DRAIN_TIMEOUT || '3m');

// Tras el último POST, la saga sana cierra en lo que tarda un scrape fresco y una vuelta de sondeo
// (unos 10 s). Una saga más lenta que la llegada acumula cola y tarda más en vaciarla: a 500/min
// durante 11 min, 30 s caza un déficit de más de un ~4 % (ADR-023)
const DRAIN_MAX_S = 30;

// El stock lo repone run.sh: los SKU de demo se agotarían en medio minuto (ADR-023)
const SKU = 'SKU-LOAD';
// Importes que el simulador cobra a la primera: sin .13, .77 ni .99 y por debajo de 5000 (§5.3)
const PRECIOS_COBRADOS = [19.9, 24.5, 42.0, 7.25, 63.4];
// .13 es CARD_DECLINED, permanente: la orden se compensa sin reintentos
const PRECIO_RECHAZADO = 10.13;
const UNA_DE_CADA = 20;

// Lo que mide teardown() en Prometheus. Las cinco primeras tienen umbral; las demás son para el informe
const sagaUnfinished = new Gauge('saga_unfinished');
const sagaDrain = new Gauge('saga_drain_seconds');
const sagaTimeouts = new Counter('saga_timeouts');
const sagaOutOfStock = new Counter('saga_out_of_stock');
const dlqMessages = new Counter('dlq_messages');
const ordersCreated = new Gauge('orders_created');
const ordersConfirmed = new Gauge('orders_confirmed');
const ordersDeclined = new Gauge('orders_declined');
const sagaP95 = new Gauge('saga_p95_seconds');
const outboxLagMax = new Gauge('outbox_lag_max_seconds');
const queueDepthMax = new Gauge('queue_depth_max');

export const options = {
    scenarios: {
        // Fuera de los umbrales: arranque de JIT, pools y caches
        warmup: {
            executor: 'ramping-arrival-rate',
            startRate: 0,
            timeUnit: '1m',
            stages: [{ target: RATE, duration: WARMUP }],
            preAllocatedVUs: 10,
            maxVUs: 50,
        },
        // Modelo abierto: las órdenes salen a su hora responda como responda el servidor. Si no hay
        // VU libre para lanzar una, k6 la cuenta en dropped_iterations en vez de bajar el ritmo.
        sustained: {
            executor: 'constant-arrival-rate',
            rate: RATE,
            timeUnit: '1m',
            duration: DURATION,
            startTime: WARMUP,
            preAllocatedVUs: 20,
            maxVUs: 100,
        },
    },
    thresholds: {
        'http_req_duration{scenario:sustained}': ['p(95)<200'],
        'http_req_failed{scenario:sustained}': ['rate<0.01'],
        'dropped_iterations{scenario:sustained}': ['count==0'],
        saga_unfinished: ['value==0'],
        saga_drain_seconds: [`value<${DRAIN_MAX_S}`],
        saga_timeouts: ['count==0'],
        saga_out_of_stock: ['count==0'],
        dlq_messages: ['count==0'],
    },
    summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
    setupTimeout: '1m',
    teardownTimeout: `${DRAIN_TIMEOUT_S + 120}s`,
};

export function setup() {
    const arriba = scalar('sum(up{job="orderflow"})');
    if (arriba < 4) {
        exec.test.abort(`Prometheus ve ${arriba} de los 4 servicios arriba: arranca los que faltan`);
    }
    console.log(
        `config: ${RATE} órdenes/min, calentamiento ${WARMUP}, sostenido ${DURATION}, ` +
            `espera de cierre ${DRAIN_TIMEOUT_S} s, contra ${BASE_URL}`,
    );
    // Que no haya órdenes abiertas lo comprueba run.sh en order_db. Aquí no se puede: los contadores son
    // del proceso, y una orden de antes de arrancar order-service que cierra después deja "creadas -
    // cerradas" desviado para siempre, sin ninguna orden abierta (ADR-023).
    // Los contadores de partida salen de un scrape posterior a ese SELECT: con uno anterior, una orden
    // que cerrara entre los dos contaría como cerrada en esta corrida.
    const desde = Date.now() / 1000;
    esperar(() => sampleTime('orderflow_orders_total') > desde, 30, 'un scrape de order-service al empezar');
    return { startedAt: Date.now(), ...contadores() };
}

export default function () {
    const n = exec.scenario.iterationInTest;
    const unitPrice = n % UNA_DE_CADA === 0 ? PRECIO_RECHAZADO : PRECIOS_COBRADOS[n % PRECIOS_COBRADOS.length];
    const body = JSON.stringify({
        customerId: crypto.randomUUID(),
        currency: 'EUR',
        lines: [{ sku: SKU, qty: 1, unitPrice }],
    });
    const res = http.post(`${BASE_URL}/api/v1/orders`, body, {
        headers: { 'Content-Type': 'application/json', 'Idempotency-Key': crypto.randomUUID() },
        tags: { name: 'POST /api/v1/orders' },
    });
    check(res, { 'POST 201': (r) => r.status === 201 });
}

export function teardown(inicio) {
    // Una muestra raspada antes del último POST no lo incluye: con ella, "creadas == cerradas" podría
    // cumplirse con órdenes aún sin contar. Se espera a un scrape de order-service posterior a este punto.
    const desde = Date.now() / 1000;
    esperar(() => sampleTime('orderflow_orders_total') > desde, 30, 'un scrape de order-service tras el último POST');

    let fin = contadores();
    const limite = Date.now() + DRAIN_TIMEOUT_S * 1000;
    while (fin.terminal - inicio.terminal < fin.created - inicio.created && Date.now() < limite) {
        sleep(5);
        fin = contadores();
    }
    // Si se agotó la espera, vale el plazo entero y también falla saga_unfinished
    const cierre = Date.now() / 1000 - desde;

    const creadas = fin.created - inicio.created;
    const sinCerrar = creadas - (fin.terminal - inicio.terminal);
    sagaUnfinished.add(sinCerrar);
    sagaDrain.add(cierre);
    sagaTimeouts.add(fin.timeouts - inicio.timeouts);
    sagaOutOfStock.add(fin.outOfStock - inicio.outOfStock);
    dlqMessages.add(fin.dlq - inicio.dlq);
    ordersCreated.add(creadas);
    ordersConfirmed.add(fin.confirmed - inicio.confirmed);
    ordersDeclined.add(fin.declined - inicio.declined);

    // Toda la corrida, calentamiento incluido, en la resolución del scrape (5 s)
    const ventana = `${Math.ceil((Date.now() - inicio.startedAt) / 1000)}s`;
    informe(
        sagaP95,
        `histogram_quantile(0.95, sum by (le) (increase(orderflow_saga_duration_seconds_bucket{outcome="confirmed"}[${ventana}])))`,
    );
    informe(outboxLagMax, `max_over_time(max(orderflow_outbox_lag_seconds)[${ventana}:5s])`);
    informe(queueDepthMax, `max_over_time(max(rabbitmq_queue_messages_ready{queue=~"q[.][^.]+[.][^.]+"})[${ventana}:5s])`);

    console.log(`saga: ${creadas} creadas, ${sinCerrar} sin cerrar, cerró ${Math.round(cierre)} s tras el último POST`);
}

function contadores() {
    return {
        created: scalar('sum(orderflow_orders_total)'),
        terminal: scalar('sum(orderflow_orders_terminal_total)'),
        confirmed: scalar('sum(orderflow_orders_terminal_total{status="CONFIRMED"})'),
        declined: scalar('sum(orderflow_orders_terminal_total{reason="CARD_DECLINED"})'),
        timeouts: scalar('sum(orderflow_orders_terminal_total{reason="SAGA_TIMEOUT"})'),
        outOfStock: scalar('sum(orderflow_orders_terminal_total{reason="OUT_OF_STOCK"})'),
        // Las series de desenlace de cada consumidor nacen con su primer mensaje (ADR-021)
        dlq: scalarOrZero('sum(orderflow_messages_processed_total{result="dlq"})'),
    };
}

function informe(gauge, expr) {
    const valor = scalar(expr);
    if (Number.isFinite(valor)) {
        gauge.add(valor);
    } else {
        console.warn(`sin valor para el informe: ${expr}`);
    }
}

function esperar(condicion, segundos, que) {
    const limite = Date.now() + segundos * 1000;
    while (!condicion()) {
        if (Date.now() >= limite) {
            throw new Error(`no llegó ${que} en ${segundos} s`);
        }
        sleep(1);
    }
}

function seconds(duracion) {
    const m = /^(\d+)(s|m)$/.exec(duracion);
    if (!m) {
        throw new Error(`duración no válida: ${duracion} (usa 90s o 3m)`);
    }
    return Number(m[1]) * (m[2] === 'm' ? 60 : 1);
}
