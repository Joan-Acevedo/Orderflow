// Consultas instantáneas a la API HTTP de Prometheus (ADR-023). Las usan setup() y teardown() de
// create-orders.js para comprobar desde el servidor que la saga se pone al día.
//
// Una consulta sin resultado lanza un error y nunca devuelve 0: si Prometheus no raspa
// order-service, "0 creadas y 0 cerradas" daría la saga por cerrada sin haber visto nada.
import http from 'k6/http';

const PROMETHEUS_URL = __ENV.ORDERFLOW_PROMETHEUS_URL || 'http://prometheus:9090';

// Estas peticiones no son la carga: van etiquetadas para que no se mezclen con el POST
const TAGS = { name: 'prometheus' };

function query(expr) {
    const res = http.get(`${PROMETHEUS_URL}/api/v1/query?query=${encodeURIComponent(expr)}`, {
        tags: TAGS,
    });
    if (res.status !== 200) {
        throw new Error(`Prometheus respondió ${res.status} a ${expr}: ${res.body}`);
    }
    const body = res.json();
    if (body.status !== 'success') {
        throw new Error(`Prometheus no evaluó ${expr}: ${body.error}`);
    }
    return body.data;
}

function firstSample(expr) {
    const data = query(expr);
    // scalar() de PromQL devuelve 'scalar'; una agregación, un vector de una serie
    if (data.resultType === 'scalar') {
        return data.result;
    }
    if (data.result.length === 0) {
        throw new Error(`sin datos para ${expr}`);
    }
    if (data.result.length > 1) {
        throw new Error(`${expr} devolvió ${data.result.length} series; se esperaba una`);
    }
    return data.result[0].value;
}

/** Valor de una expresión que devuelve una sola serie. NaN sale como NaN, no como error. */
export function scalar(expr) {
    return Number(firstSample(expr)[1]);
}

/** Igual que scalar(), pero 0 si la expresión no devuelve ninguna serie (contadores que aún no existen). */
export function scalarOrZero(expr) {
    const data = query(expr);
    if (data.resultType === 'vector' && data.result.length === 0) {
        return 0;
    }
    return scalar(expr);
}

/**
 * Instante (segundos desde epoch) del último scrape de un selector. Va sobre las series crudas:
 * timestamp() de una agregación devolvería la hora de la consulta, no la del scrape.
 */
export function sampleTime(selector) {
    return scalar(`max(timestamp(${selector}))`);
}
