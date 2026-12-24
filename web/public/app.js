// Front de prueba de OrderFlow (tarea 5.2, ADR-027). Sin framework ni build: las vistas se eligen por
// el hash de la URL, y la de Laboratorio está en laboratorio.js. Todo texto que llega de la API se pinta con textContent, nunca como HTML.
'use strict';

const CLIENTE = 'c0ffee00-0000-4000-8000-000000000001'; // el mismo de la demo y de Bruno
const DIVISA = 'EUR';
const CLAVE_ORDENES = 'orderflow.ordenes';
const MAX_ORDENES = 30;
const SONDEO_MS = 1000;
// Los emails salen después de cerrar la orden: se siguen esperando este rato
const ESPERA_EMAILS_MS = 15000;

// Cantidad 1 en los pagos que fallan: el simulador mira el TOTAL, y 2 × 19.13 ya no acaba en .13
const PAGOS = [
  { id: 'correcto', texto: 'Correcto', precio: '25.00' },
  { id: 'rechazado', texto: 'Tarjeta rechazada', precio: '19.13', cantidad: 1 },
  { id: 'fondos', texto: 'Sin fondos', precio: '19.77', cantidad: 1 },
  { id: 'inestable', texto: 'Pasarela inestable: falla tres veces', precio: '19.99', cantidad: 1 },
  { id: 'caida', texto: 'Pasarela caída', precio: '6000.00', cantidad: 1 },
];

const ESTADOS = {
  PENDING: { texto: 'Recibida, esperando la reserva de stock', clase: 'espera' },
  INVENTORY_RESERVED: { texto: 'Stock reservado, esperando el pago', clase: 'espera' },
  COMPENSATING: { texto: 'Cancelando: devolviendo el stock', clase: 'espera' },
  CONFIRMED: { texto: 'Confirmada', clase: 'bien' },
  CANCELLED: { texto: 'Cancelada', clase: 'mal' },
};

const MOTIVOS = {
  CARD_DECLINED: 'tarjeta rechazada',
  INSUFFICIENT_FUNDS: 'fondos insuficientes',
  OUT_OF_STOCK: 'no hay stock suficiente',
  UNKNOWN_SKU: 'el producto no existe',
  SAGA_TIMEOUT: 'el proceso no terminó a tiempo',
};

const EVENTOS = {
  'inventory.reserved.v1': 'Stock reservado',
  'inventory.reservation_failed.v1': 'No se pudo reservar el stock',
  'inventory.released.v1': 'Stock devuelto',
  'payment.succeeded.v1': 'Pago cobrado',
  'payment.failed.v1': 'Pago rechazado',
  'payment.refunded.v1': 'Pago devuelto',
  'order.timed_out.v1': 'Plazo vencido',
};

const $ = (id) => document.getElementById(id);
const esTerminal = (estado) => estado === 'CONFIRMED' || estado === 'CANCELLED';

// --- DOM y formato --------------------------------------------------------------------------------

/** el('p', {class: 'nota'}, 'texto', otroNodo): los hijos de texto se escapan solos. */
function el(etiqueta, atributos = {}, ...hijos) {
  const nodo = document.createElement(etiqueta);
  for (const [nombre, valor] of Object.entries(atributos)) {
    nodo.setAttribute(nombre, valor);
  }
  nodo.append(...hijos.filter((hijo) => hijo !== null && hijo !== undefined));
  return nodo;
}

const enlaceExterno = (url, texto) => el('a', { href: url, target: '_blank', rel: 'noopener' }, texto);
const dinero = (importe, divisa) => `${Number(importe).toFixed(2)} ${divisa}`;
const hora = (instante) => new Date(instante).toLocaleTimeString('es');
const fecha = (instante) => new Date(instante).toLocaleString('es');

function tabla(cabeceras, filas) {
  return el('div', { class: 'tabla' }, el('table', {},
    el('thead', {}, el('tr', {}, ...cabeceras.map((c) => el('th', { scope: 'col' }, c)))),
    el('tbody', {}, ...filas.map((fila) => el('tr', {}, ...fila.map((celda) => el('td', {}, celda)))))));
}

// --- API ------------------------------------------------------------------------------------------

class ErrorApi extends Error {
  constructor(estado, mensaje) {
    super(mensaje);
    this.estado = estado;
  }
}

async function pedir(url, opciones) {
  let respuesta;
  try {
    respuesta = await fetch(url, opciones);
  } catch {
    throw new ErrorApi(0, 'No hay conexión con el servidor');
  }
  const cuerpo = await respuesta.json().catch(() => null);
  if (!respuesta.ok) {
    // La API responde ProblemDetail (RFC 9457); un 502 de nginx trae HTML
    const detalle = cuerpo?.detail ?? cuerpo?.title ?? 'el servicio no responde';
    throw new ErrorApi(respuesta.status, `Error ${respuesta.status}: ${detalle}`);
  }
  if (cuerpo === null) {
    throw new ErrorApi(respuesta.status, 'El servidor devolvió una respuesta ilegible');
  }
  return cuerpo;
}

const crearOrden = (clave, sku, cantidad, precio) => pedir('/api/v1/orders', {
  method: 'POST',
  headers: { 'Content-Type': 'application/json', 'Idempotency-Key': clave },
  body: JSON.stringify({ customerId: CLIENTE, currency: DIVISA, lines: [{ sku, qty: cantidad, unitPrice: precio }] }),
});
const pedirStock = () => pedir('/api/v1/stock');
const pedirEmails = (id) => pedir(`/mail/search?query=${encodeURIComponent(id)}`).then((r) => r.messages);

// --- órdenes guardadas en el navegador ------------------------------------------------------------

function ordenesGuardadas() {
  try {
    const ids = JSON.parse(localStorage.getItem(CLAVE_ORDENES));
    return Array.isArray(ids) ? ids : [];
  } catch {
    return [];
  }
}

function guardarOrden(id) {
  const ids = [id, ...ordenesGuardadas().filter((otro) => otro !== id)].slice(0, MAX_ORDENES);
  localStorage.setItem(CLAVE_ORDENES, JSON.stringify(ids));
}

// --- una orden ------------------------------------------------------------------------------------

/** El último motivo que trae el timeline: el del pago, el de la reserva o el del plazo vencido. */
function motivoDe(eventos) {
  const codigo = eventos.map((e) => e.event?.data?.reason).filter(Boolean).at(-1);
  return codigo ? `${MOTIVOS[codigo] ?? 'otro motivo'} (${codigo})` : null;
}

function pasosDe(orden, eventos) {
  const hubo = (tipo) => eventos.some((e) => e.eventType === tipo && e.outcome === 'APPLIED');
  const paso = (texto, marca, clase) => el('li', { class: clase }, `${marca} ${texto}`);
  const cancelada = orden.status === 'CANCELLED';
  const pasos = [paso('Recibida', '✓', 'bien')];

  if (hubo('inventory.reserved.v1')) pasos.push(paso('Stock reservado', '✓', 'bien'));
  else if (hubo('inventory.reservation_failed.v1')) pasos.push(paso('Sin stock', '✗', 'mal'));
  else if (!cancelada) pasos.push(paso('Reserva de stock', '…', 'espera'));

  if (hubo('payment.succeeded.v1')) pasos.push(paso('Pagada', '✓', 'bien'));
  else if (hubo('payment.failed.v1')) pasos.push(paso('Pago rechazado', '✗', 'mal'));
  else if (hubo('order.timed_out.v1')) pasos.push(paso('Plazo vencido', '✗', 'mal'));
  else if (!cancelada) pasos.push(paso('Pago', '…', 'espera'));

  if (hubo('inventory.released.v1')) pasos.push(paso('Stock devuelto', '✓', 'bien'));
  if (orden.status === 'CONFIRMED') pasos.push(paso('Confirmada', '✓', 'bien'));
  if (cancelada) pasos.push(paso('Cancelada', '✗', 'mal'));
  return el('ul', { class: 'pasos' }, ...pasos);
}

function tablaDeEventos(eventos) {
  if (eventos.length === 0) return el('p', { class: 'nota' }, 'Todavía no ha llegado ninguno.');
  return tabla(['Hora', 'Evento', 'Cambio de estado'], eventos.map((e) => [
    hora(e.occurredAt),
    el('div', {}, EVENTOS[e.eventType] ?? e.eventType,
      el('details', {}, el('summary', { class: 'nota' }, e.eventType),
        el('pre', {}, JSON.stringify(e.event, null, 2)))),
    e.outcome === 'APPLIED' ? `${e.fromStatus} → ${e.toStatus}` : 'Llegó tarde y se ignoró',
  ]));
}

function tablaDeEmails(emails) {
  if (emails === null) return el('p', { class: 'nota' }, 'No se pueden leer los emails ahora mismo.');
  if (emails.length === 0) return el('p', { class: 'nota' }, 'Todavía no ha salido ninguno.');
  const porFecha = [...emails].sort((a, b) => a.Created.localeCompare(b.Created));
  return tabla(['Hora', 'Asunto', 'Texto'], porFecha.map((m) => [hora(m.Created), m.Subject, m.Snippet]));
}

function enlaceATraza(orden, eventos) {
  const correlacion = eventos.find((e) => e.event?.correlationid)?.event.correlationid;
  if (!correlacion || !puertos) return null;
  const etiquetas = encodeURIComponent(JSON.stringify({ 'orderflow.correlation_id': correlacion }));
  // Jaeger responde 400 sin un rango de tiempo. Va en microsegundos y es el de la orden, no «la última
  // hora»: así también encuentra las antiguas
  const margenMs = 60000;
  const desde = (Date.parse(orden.createdAt) - margenMs) * 1000;
  const hasta = (Date.parse(eventos.at(-1).occurredAt) + margenMs) * 1000;
  return el('p', {}, enlaceExterno(
    `${enElHost(puertos.jaegerPort)}/search?service=order-service&tags=${etiquetas}`
      + `&start=${desde}&end=${hasta}&lookback=custom`,
    'Ver el recorrido por los servicios en Jaeger'));
}

function pintarOrden(orden, eventos, emails) {
  const estado = ESTADOS[orden.status] ?? { texto: orden.status, clase: '' };
  const motivo = orden.status === 'CANCELLED' ? motivoDe(eventos) : null;
  return el('article', { class: 'panel' },
    el('h2', {}, `Orden ${orden.id}`),
    el('p', { class: estado.clase, role: 'status' }, el('strong', {}, estado.texto), motivo ? `: ${motivo}` : ''),
    pasosDe(orden, eventos),
    tabla(['Producto', 'Cantidad', 'Precio'],
      orden.lines.map((l) => [l.sku, String(l.qty), dinero(l.unitPrice, orden.currency)])),
    el('p', {}, `Total: ${dinero(orden.totalAmount, orden.currency)} · ${fecha(orden.createdAt)}`),
    el('h3', {}, 'Eventos'),
    tablaDeEventos(eventos),
    el('h3', {}, 'Emails'),
    tablaDeEmails(emails),
    enlaceATraza(orden, eventos));
}

/**
 * Sigue una orden hasta que se cierra y han salido sus dos emails. Devuelve la función que lo para.
 * Solo repinta si algo cambió: así no se cierran los detalles que el usuario tenga abiertos.
 */
function seguirOrden(contenedor, id, alActualizar = () => {}) {
  let parado = false;
  let temporizador;
  let pintado;
  let cerradaEn = null;

  async function vuelta() {
    let seguir = true;
    try {
      const url = `/api/v1/orders/${encodeURIComponent(id)}`;
      const orden = await pedir(url);
      // El timeline se pide después de la orden: si está cerrada, ya trae el evento que la cerró
      const [eventos, emails] = await Promise.all([
        pedir(`${url}/events`),
        pedirEmails(id).catch(() => null),
      ]);
      if (parado) return;
      const visto = JSON.stringify([orden, eventos, emails?.map((m) => m.ID)]);
      if (visto !== pintado) {
        contenedor.replaceChildren(pintarOrden(orden, eventos, emails));
        pintado = visto;
      }
      alActualizar();
      if (esTerminal(orden.status)) {
        cerradaEn ??= Date.now();
        seguir = (emails?.length ?? 0) < 2 && Date.now() - cerradaEn < ESPERA_EMAILS_MS;
      }
    } catch (error) {
      if (parado) return;
      const noExiste = error.estado === 404 || error.estado === 400;
      contenedor.replaceChildren(el('p', { class: 'panel mal' }, noExiste
        ? 'Esta orden no existe. Si se borraron los datos de la pila, es normal.'
        : `${error.message}. Se sigue intentando…`));
      pintado = undefined;
      seguir = !noExiste;
    }
    if (seguir && !parado) temporizador = setTimeout(vuelta, SONDEO_MS);
  }

  vuelta();
  return () => {
    parado = true;
    clearTimeout(temporizador);
  };
}

// --- vista Comprar --------------------------------------------------------------------------------

let claveUltimaCompra = null;
let pararCompra = () => {};
let stockAntes = null; // el del producto comprado, para comparar

/** Lo que hará el simulador con ese total. Mismas reglas y orden que payment-service. */
function resultadoPrevisto(centimos) {
  const decimales = centimos % 100;
  if (decimales === 13) return 'el pago se rechaza por tarjeta y la orden se cancela.';
  if (centimos > 500000) return 'la pasarela no responde. Se reintenta y, a los 2-3 minutos, la orden se cancela.';
  if (decimales === 99) return 'la pasarela falla tres veces. El plazo vence antes del cuarto intento: a los 2-3 minutos la orden se cancela.';
  if (decimales === 77) return 'el pago se rechaza por falta de fondos y la orden se cancela.';
  return 'el pago se acepta y la orden se confirma, si hay stock.';
}

function actualizarPrevisto() {
  // Los mismos límites que la API: precio con dos decimales como mucho y cantidad entera
  const precioValido = /^\d+(\.\d{1,2})?$/.test($('precio').value);
  const centimos = Math.round(Number($('precio').value) * 100) * Number($('cantidad').value);
  $('previsto').textContent = precioValido && Number.isInteger(Number($('cantidad').value)) && centimos > 0
    ? `Total ${dinero(centimos / 100, DIVISA)}: ${resultadoPrevisto(centimos)}`
    : 'Con estos datos, la API debe rechazar la compra.';
}

async function actualizarStock() {
  let stock;
  try {
    stock = await pedirStock();
  } catch (error) {
    $('stock').textContent = `No se puede leer el stock. ${error.message}`;
    return null;
  }
  const lista = $('sku');
  if (stock.map((s) => s.sku).join() !== [...lista.options].map((o) => o.value).join()) {
    const elegido = lista.value;
    lista.replaceChildren(...stock.map((s) => el('option', { value: s.sku }, s.sku)));
    if (stock.some((s) => s.sku === elegido)) lista.value = elegido;
  }
  const texto = (s) => `${s.available} disponibles, ${s.reserved} reservados`;
  const actual = stock.find((s) => s.sku === lista.value);
  const comparar = actual && stockAntes?.sku === actual.sku;
  $('stock').textContent = !actual ? 'No hay productos.'
    : comparar ? `Stock antes de comprar: ${texto(stockAntes)}. Ahora: ${texto(actual)}.`
      : `Stock: ${texto(actual)}.`;
  return actual ?? null;
}

function avisar(texto, clase) {
  $('aviso').className = clase;
  $('aviso').textContent = texto;
}

async function comprar(clave, esRepeticion) {
  // Antes de enviar: si la respuesta se pierde, «Repetir» usa la misma clave y no duplica la orden
  claveUltimaCompra = clave;
  const botones = [$('compra').querySelector('[type=submit]'), $('repetir')];
  botones.forEach((boton) => { boton.disabled = true; });
  avisar('', '');
  try {
    if (!esRepeticion) {
      stockAntes = null;
      stockAntes = await actualizarStock();
    }
    // Un campo vacío va como null, para que lo rechace la API y no esta página
    const numero = (campo) => (campo.value === '' ? null : Number(campo.value));
    const orden = await crearOrden(clave, $('sku').value, numero($('cantidad')), numero($('precio')));
    const yaExistia = ordenesGuardadas().includes(orden.id);
    guardarOrden(orden.id);
    avisar(yaExistia
      ? `La API devolvió la misma orden, ${orden.id}: no se ha creado otra.`
      : 'Compra aceptada. La orden avanza sola:', 'bien');
    pararCompra();
    pararCompra = seguirOrden($('orden-comprada'), orden.id, actualizarStock);
  } catch (error) {
    // El detalle de un 400 no dice qué campo falla: los únicos que se escriben a mano son estos dos
    const pista = error.estado === 400 ? '. Revisa la cantidad y el precio.' : '';
    avisar(`La compra no se ha aceptado. ${error.message}${pista}`, 'mal');
  } finally {
    botones.forEach((boton) => { boton.disabled = false; });
  }
}

function prepararCompra() {
  $('pagos').append(...PAGOS.map((pago, i) => {
    const opcion = el('input', { type: 'radio', name: 'pago', value: pago.id });
    opcion.checked = i === 0;
    opcion.addEventListener('change', () => {
      $('precio').value = pago.precio;
      if (pago.cantidad) $('cantidad').value = pago.cantidad;
      actualizarPrevisto();
    });
    return el('label', {}, opcion, ` ${pago.texto}`);
  }));
  $('compra').addEventListener('input', actualizarPrevisto);
  $('sku').addEventListener('change', actualizarStock);
  $('compra').addEventListener('submit', (evento) => {
    evento.preventDefault();
    comprar(`web-${crypto.randomUUID()}`, false);
  });
  $('repetir').addEventListener('click', () => comprar(claveUltimaCompra, true));
  actualizarPrevisto();
}

// --- vista Mis órdenes ----------------------------------------------------------------------------

async function pintarLista() {
  const ids = ordenesGuardadas();
  if (ids.length === 0) {
    $('lista').replaceChildren(el('p', {}, 'Todavía no has comprado nada. ', el('a', { href: '#comprar' }, 'Comprar')));
    return;
  }
  const filas = await Promise.all(ids.map(async (id) => {
    const enlace = el('a', { href: `#orden/${id}` }, id.slice(0, 8));
    try {
      const orden = await pedir(`/api/v1/orders/${encodeURIComponent(id)}`);
      const estado = ESTADOS[orden.status] ?? { texto: orden.status, clase: '' };
      return [enlace, fecha(orden.createdAt), orden.lines.map((l) => `${l.qty} × ${l.sku}`).join(', '),
        dinero(orden.totalAmount, orden.currency), el('span', { class: estado.clase }, estado.texto)];
    } catch (error) {
      return [enlace, '', '', '', error.estado === 404 ? 'Ya no existe' : error.message];
    }
  }));
  $('lista').replaceChildren(tabla(['Orden', 'Fecha', 'Productos', 'Total', 'Estado'], filas));
}

// --- navegación y arranque ------------------------------------------------------------------------

let puertos = null;
let pararOrdenAbierta = () => {};

const enElHost = (puerto) => `http://${location.hostname}:${puerto}`;

function navegar() {
  const [vista, id] = location.hash.slice(1).split('/');
  const actual = ['ordenes', 'orden', 'laboratorio'].includes(vista) ? vista : 'comprar';
  for (const nombre of ['comprar', 'ordenes', 'orden', 'laboratorio']) {
    $(`vista-${nombre}`).hidden = nombre !== actual;
  }
  const pestana = actual === 'orden' ? 'ordenes' : actual;
  for (const enlace of document.querySelectorAll('nav a[href^="#"]')) {
    enlace.toggleAttribute('aria-current', enlace.getAttribute('href') === `#${pestana}`);
  }
  pararOrdenAbierta();
  salirDelLaboratorio();
  if (actual === 'comprar') actualizarStock();
  if (actual === 'ordenes') pintarLista();
  if (actual === 'laboratorio') entrarEnLaboratorio();
  if (actual === 'orden') {
    $('orden-abierta').replaceChildren();
    pararOrdenAbierta = seguirOrden($('orden-abierta'), id ?? '');
  }
}

async function arrancar() {
  prepararCompra();
  prepararLaboratorio();
  puertos = await pedir('/config.json').catch(() => null);
  if (puertos) {
    $('herramientas').append(
      enlaceExterno(enElHost(puertos.jaegerPort), 'Jaeger'),
      enlaceExterno(enElHost(puertos.grafanaPort), 'Grafana'),
      enlaceExterno(enElHost(puertos.mailpitPort), 'Mailpit'));
  }
  window.addEventListener('hashchange', navegar);
  navegar();
}

// Con todos los scripts ya cargados: arrancar() usa laboratorio.js
document.addEventListener('DOMContentLoaded', arrancar);
