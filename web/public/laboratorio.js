// Vista Laboratorio (tarea 5.3, ADR-027): provoca los fallos y enseña cómo responde el sistema. Usa las
// funciones de app.js, que se carga antes.
'use strict';

const DLQS = [
  { cola: 'q.order.saga.dlq', de: 'order-service' },
  { cola: 'q.inventory.order-created.dlq', de: 'inventory-service' },
  { cola: 'q.payment.inventory-reserved.dlq', de: 'payment-service' },
  { cola: 'q.notification.order.dlq', de: 'notification-service' },
];
const LIMITE_DLQ = 100; // el máximo que admite el peek
const COPIAS = 20;
const CONSUMIDORES_DE_LA_RESERVA = 2; // payment y la saga de order-service
const ORDENES_CIRCUITO = 20; // el tamaño de la ventana del circuit breaker
const SONDEO_ESTADO_MS = 2000;
const CIRCUITO = {
  closed: ['Cerrado: los pagos pasan', 'bien'],
  open: ['Abierto: no se llama a la pasarela', 'mal'],
  half_open: ['Semiabierto: probando con unos pocos pagos', 'espera'],
};

const pausa = (ms) => new Promise((seguir) => { setTimeout(seguir, ms); });

// --- métricas y mensajes --------------------------------------------------------------------------

/** Las series de una consulta de Prometheus: [{etiquetas, valor}]. Van unos segundos por detrás. */
async function consultar(consulta) {
  const respuesta = await pedir(`/metrics/query?query=${encodeURIComponent(consulta)}`);
  return respuesta.data.result.map((serie) => ({ etiquetas: serie.metric, valor: Number(serie.value[1]) }));
}

const sumar = (series) => (series.length === 0 ? NaN : series.reduce((total, s) => total + s.valor, 0));

const duplicadosDescartados = () => consultar(
  'orderflow_messages_processed_total{result="duplicate",consumer=~"payment.inventory-reserved|order.saga"}').then(sumar);

async function publicar(tipo, id, cuerpo) {
  const respuesta = await pedir('/lab/publish', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      routing_key: tipo,
      payload: cuerpo,
      payload_encoding: 'string',
      properties: { message_id: id, type: tipo, content_type: 'application/json', delivery_mode: 2 },
    }),
  });
  if (respuesta.routed !== true) throw new Error('RabbitMQ no entregó el mensaje a ninguna cola');
}

/** Ejecuta un experimento con su botón desactivado y pinta en su sitio el resultado o el error. */
function experimento(boton, salida, accion) {
  $(boton).addEventListener('click', async () => {
    const decir = (texto, clase = 'espera') => $(salida).replaceChildren(el('p', { class: clase }, texto));
    $(boton).disabled = true;
    try {
      await accion(decir);
    } catch (error) {
      decir(error.message, 'mal');
    } finally {
      $(boton).disabled = false;
    }
  });
}

// --- estado del sistema ---------------------------------------------------------------------------

let pararEstado = () => {};
let ultimoCircuito = null;

async function pintarEstado() {
  const [arriba, pendientes, circuito, duplicados] = await Promise.all([
    consultar('up{job="rabbitmq"}').then(sumar),
    consultar('orderflow_outbox_pending').then(sumar),
    consultar('resilience4j_circuitbreaker_state{name="payment-gateway"} == 1'),
    consultar('orderflow_messages_processed_total{result="duplicate"}').then(sumar),
  ]);
  const numero = (valor) => (Number.isFinite(valor) ? String(valor) : 'sin datos');
  const estado = circuito[0]?.etiquetas.state;
  const [texto, clase] = CIRCUITO[estado] ?? ['sin datos', 'espera'];
  $('estado').replaceChildren(tabla(['Pieza', 'Ahora'], [
    ['RabbitMQ', arriba === 1 ? el('span', { class: 'bien' }, 'En marcha') : el('span', { class: 'mal' }, 'Parado')],
    ['Eventos guardados, esperando a RabbitMQ (outbox)', numero(pendientes)],
    ['Circuit breaker de la pasarela de pago', el('span', { class: clase }, texto)],
    ['Mensajes duplicados descartados', numero(duplicados)],
  ]));
  if (estado && estado !== ultimoCircuito) {
    if (ultimoCircuito !== null) {
      $('historial-circuito').prepend(el('li', {}, `${hora(Date.now())} · ${texto}`));
    }
    ultimoCircuito = estado;
  }
}

function seguirEstado() {
  let parado = false;
  (async () => {
    while (!parado) {
      await pintarEstado().catch((error) => {
        $('estado').replaceChildren(el('p', { class: 'mal' }, `No se pueden leer las métricas. ${error.message}`));
      });
      await pausa(SONDEO_ESTADO_MS);
    }
  })();
  return () => { parado = true; };
}

// --- mensaje duplicado ----------------------------------------------------------------------------

/** La compra más reciente de este navegador que llegó a reservar stock, con su evento original. */
async function ordenConReserva() {
  for (const id of ordenesGuardadas()) {
    const eventos = await pedir(`/api/v1/orders/${encodeURIComponent(id)}/events`).catch(() => []);
    const reserva = eventos.find((e) => e.eventType === 'inventory.reserved.v1');
    if (reserva) return { id, evento: reserva.event };
  }
  throw new Error('Primero haz una compra que llegue a reservar stock.');
}

async function duplicar(decir) {
  const { id, evento } = await ordenConReserva();
  const url = `/api/v1/orders/${id}`;
  const foto = async () => {
    const [orden, eventos, stock] = await Promise.all([pedir(url), pedir(`${url}/events`), pedirStock()]);
    const items = stock.filter((s) => orden.lines.some((l) => l.sku === s.sku));
    return {
      estado: orden.status,
      eventos: String(eventos.length),
      stock: items.map((s) => `${s.sku}: ${s.available} disponibles, ${s.reserved} reservados`).join('; '),
    };
  };
  const antes = await foto();
  const contadorAntes = await duplicadosDescartados();
  decir(`Enviando ${COPIAS} copias del evento «stock reservado» de la orden ${id.slice(0, 8)}…`);
  await Promise.all(Array.from({ length: COPIAS }, () => publicar(evento.type, evento.id, JSON.stringify(evento))));

  const esperados = COPIAS * CONSUMIDORES_DE_LA_RESERVA;
  let descartados = 0;
  for (let i = 0; i < 30 && !(descartados >= esperados); i++) {
    await pausa(1000);
    descartados = await duplicadosDescartados() - contadorAntes;
  }
  const despues = await foto();
  const igual = JSON.stringify(antes) === JSON.stringify(despues);
  const bien = igual && descartados >= esperados;
  $('salida-duplicado').replaceChildren(
    el('p', { class: bien ? 'bien' : 'mal' }, bien
      ? `Las ${COPIAS} copias llegaron a payment-service y a order-service: ${descartados} duplicados descartados y nada ha cambiado.`
      : `Se esperaban ${esperados} duplicados descartados y se han contado ${descartados}. ${igual ? 'La orden no ha cambiado.' : 'La orden o el stock han cambiado.'}`),
    tabla(['', 'Antes', 'Después'], [
      ['Estado de la orden', antes.estado, despues.estado],
      ['Eventos en su historial', antes.eventos, despues.eventos],
      ['Stock', antes.stock, despues.stock],
    ]),
    el('p', {}, el('a', { href: `#orden/${id}` }, 'Ver la orden')));
}

// --- mensaje roto y DLQ ---------------------------------------------------------------------------

async function envenenar(decir) {
  const id = `web-veneno-${crypto.randomUUID()}`;
  // Un sobre cortado a la mitad: el tipo y el id son correctos, lo único roto es el JSON
  const cortado = `{"specversion":"1.0","id":"${id}","type":"inventory.reserved.v1","data":{"orderId":`;
  await publicar('inventory.reserved.v1', id, cortado);
  decir('Mensaje roto enviado. Esperando a que lo aparten…');
  const destinos = ['q.order.saga.dlq', 'q.payment.inventory-reserved.dlq'];
  for (let i = 0; i < 15; i++) {
    await pausa(1000);
    const colas = await Promise.all(destinos.map(mirarDlq));
    if (colas.every((mensajes) => mensajes.some((m) => m.messageId === id))) {
      decir('Los dos servicios que lo recibieron lo han apartado al primer intento, sin reintentos. Está en las listas de abajo.', 'bien');
      await pintarDlqs();
      return;
    }
  }
  throw new Error('El mensaje no ha llegado a las dos colas de apartados en 15 segundos. Pulsa «Actualizar» para mirarlas.');
}

const mirarDlq = (cola) => pedir(`/api/v1/admin/dlq/${cola}?limit=${LIMITE_DLQ}`);

function pintarDlq({ cola, de }, mensajes) {
  const titulo = el('h4', {}, `${de}: ${mensajes.length === LIMITE_DLQ ? `${LIMITE_DLQ} o más` : mensajes.length} `,
    el('span', { class: 'nota' }, cola));
  if (mensajes.length === 0) return el('div', {}, titulo);
  const boton = el('button', { type: 'button', class: 'secundario' }, 'Reprocesar el primero');
  boton.addEventListener('click', () => reprocesar(cola, boton));
  const reintentos = (m) => String(m.headers['x-retry-count'] ?? 'sin datos');
  const motivo = { permanent: 'Error permanente', 'retries-exhausted': 'Reintentos agotados' };
  return el('div', {}, titulo,
    tabla(['Mensaje', 'Motivo', 'Reintentos'], mensajes.map((m) => [
      el('div', {}, m.type ?? 'sin tipo', el('details', {}, el('summary', { class: 'nota' }, m.messageId ?? 'sin id'),
        el('pre', {}, m.payload))),
      el('div', {}, motivo[m.deathReason] ?? m.deathReason ?? 'Sin diagnóstico',
        el('div', { class: 'nota' }, m.headers['x-exception-message'] ?? '')),
      reintentos(m),
    ])),
    boton);
}

async function pintarDlqs() {
  try {
    const colas = await Promise.all(DLQS.map((dlq) => mirarDlq(dlq.cola)));
    $('dlqs').replaceChildren(...colas.map((mensajes, i) => pintarDlq(DLQS[i], mensajes)));
  } catch (error) {
    $('dlqs').replaceChildren(
      el('p', { class: 'mal' }, 'No se pueden leer los mensajes apartados. Si RabbitMQ está parado, arráncalo y pulsa «Actualizar».'),
      el('p', { class: 'nota' }, error.message));
  }
}

async function reprocesar(cola, boton) {
  boton.disabled = true;
  try {
    const { target, replayed } = await pedir(`/api/v1/admin/dlq/${cola}/replay?count=1`, { method: 'POST' });
    const id = replayed[0];
    // Lo que tarda el consumidor en volver a intentarlo
    await pausa(2000);
    const volvio = (await mirarDlq(cola)).some((m) => m.messageId === id);
    $('salida-replay').className = volvio ? 'espera' : 'bien';
    $('salida-replay').textContent = replayed.length === 0 ? 'La cola ya estaba vacía.'
      : volvio ? `El mensaje volvió a ${target}, falló otra vez y está de nuevo apartado: sigue roto.`
        : `El mensaje volvió a ${target} y ya no está apartado.`;
  } catch (error) {
    $('salida-replay').className = 'mal';
    $('salida-replay').textContent = error.message;
  }
  await pintarDlqs();
}

// --- circuit breaker ------------------------------------------------------------------------------

async function abrirCircuito(decir) {
  const stock = await pedirStock();
  const mejor = stock.reduce((a, b) => (b.available > a.available ? b : a));
  if (mejor.available < ORDENES_CIRCUITO) {
    throw new Error(`Hacen falta ${ORDENES_CIRCUITO} unidades de un producto y no las hay.`);
  }
  decir(`Creando ${ORDENES_CIRCUITO} órdenes de 6000 EUR…`);
  await Promise.all(Array.from({ length: ORDENES_CIRCUITO },
    () => crearOrden(`web-circuito-${crypto.randomUUID()}`, mejor.sku, 1, 6000)));
  decir(`${ORDENES_CIRCUITO} órdenes creadas con ${mejor.sku}. Mira el estado del circuito: se abre en unos segundos y a los 10 s prueba de nuevo. En 2-3 minutos las órdenes se cancelan y el stock vuelve.`, 'bien');
}

// --- broker parado --------------------------------------------------------------------------------

let pararPrueba = () => {};

async function comprarDePrueba(decir) {
  const stock = await pedirStock();
  const producto = stock.find((s) => s.available > 0);
  if (!producto) throw new Error('No queda stock de ningún producto.');
  const orden = await crearOrden(`web-broker-${crypto.randomUUID()}`, producto.sku, 1, 25);
  guardarOrden(orden.id);
  decir('Compra aceptada:', 'bien');
  pararPrueba();
  pararPrueba = seguirOrden($('orden-prueba'), orden.id);
}

// --- arranque -------------------------------------------------------------------------------------

function prepararLaboratorio() {
  experimento('duplicar', 'salida-duplicado', duplicar);
  experimento('envenenar', 'salida-veneno', envenenar);
  experimento('abrir-circuito', 'salida-circuito', abrirCircuito);
  experimento('comprar-prueba', 'salida-prueba', comprarDePrueba);
  $('actualizar-dlqs').addEventListener('click', pintarDlqs);
}

function entrarEnLaboratorio() {
  pararEstado = seguirEstado();
  pintarDlqs();
}

function salirDelLaboratorio() {
  pararEstado();
}
