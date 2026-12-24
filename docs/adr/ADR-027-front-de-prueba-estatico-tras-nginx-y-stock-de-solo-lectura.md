# ADR-027 — El front de prueba es HTML estático tras un nginx que hace de proxy, y solo añade una lectura de stock al backend

- **Estado:** Aceptada
- **Fecha:** 2026-12-24
- **Contexto del sprint:** S5, tarea 5.1 de `docs/PLAN.md` §10 (diseño completo en §15)
- **Requisitos que atiende:** RF-14

## Contexto

El plan original excluía el front: era un proyecto aparte. El 2026-12-24 se decidió añadir uno muy
básico para que los interesados en el backend vean el flujo como un usuario final (§15.1). Lo que ya
existe y condiciona la decisión:

- **Lo que hay que enseñar está en cinco sitios:** órdenes y DLQ en order-service (`:8181`), emails en
  Mailpit, métricas en Prometheus, mensajes en la API de management de RabbitMQ y stock en
  inventory-service.
- **Son orígenes distintos para el navegador.** Los servicios no configuran CORS, y publicar en
  RabbitMQ pide credenciales.
- **El stock no se puede leer por HTTP.** Sin verlo, la compensación no se aprecia: una orden
  cancelada parece igual con el stock devuelto que sin devolver. inventory-service ya lleva servidor
  web, solo para actuator (ADR-021).
- **La API no lista órdenes,** solo devuelve una por su id.
- **Son tres pantallas de demostración** en un repositorio cuyo producto es el backend.

## Decisión

**Un contenedor `web` con nginx sirve HTML y JavaScript sin framework ni build, y reenvía las
llamadas a la red del compose.** El navegador solo habla con un origen, publicado en `127.0.0.1:8180`.

**El único cambio en los servicios es `GET /api/v1/stock` en inventory-service**, de solo lectura:
una lista ordenada por SKU con `sku`, `available` y `reserved`. Lee su propia base (invariante 5) y no
toma cerrojos, así que consultar el stock no frena una reserva.

Lo que el front puede tocar:

- **Órdenes, DLQ y replay:** la API de order-service tal como está.
- **Mailpit y Prometheus:** solo lectura.
- **RabbitMQ:** solo publicar en `orderflow.events`. nginx añade las credenciales desde variables de
  entorno; no llegan al navegador (invariante 9).
- **Docker:** nada. Para probar el broker parado, muestra el comando.

"Mis órdenes" se guarda en el `localStorage` del navegador: no se añade un listado a la API.

## Alternativas consideradas

### A — Estáticos dentro de order-service

Spring Boot los sirve sin configurar nada y ahorra un contenedor. Se descarta porque el origen único
solo resolvería sus propias rutas: para el stock, los emails, las métricas y la publicación,
order-service tendría que hacer de proxy hacia otros cuatro sistemas. Eso es código de demostración
dentro del servicio que contiene la saga.

### B — React con Vite

Es más cómodo si el front crece. Se descarta por tamaño: tres pantallas no compensan añadir Node, un
`package.json` con dependencias que actualizar y una etapa de build a un repositorio de Java.

### C — Leer el stock de Prometheus o de los eventos, sin endpoint

Evita tocar Java. Se descarta porque no hay dato que leer: ninguna métrica lleva existencias, y los
eventos dicen cuánto se reservó, no cuánto queda. Una métrica por SKU sería una etiqueta de
cardinalidad abierta para algo que es una consulta.

### D — Dar al front el socket de Docker para parar RabbitMQ

Haría el flujo del broker parado sin terminal. Se descarta por seguridad: quien controla el socket
controla la máquina, y el front no tiene autenticación.

## Consecuencias

**Positivas**

- Los servicios no conocen el front: quitarlo es borrar `web/` y un bloque del compose.
- Sin CORS y sin credenciales en el navegador.
- El endpoint de stock también sirve a Bruno y a `curl`.

**Negativas**

- **inventory-service deja de ser solo un consumidor:** tiene superficie HTTP de negocio que
  mantener. No publica puerto en el host; se llega a ella por nginx.
- **Cualquiera que abra el front puede publicar mensajes y reprocesar DLQ.** Es el mismo límite de
  ADR-013, ampliado: solo es aceptable mientras escuche en 127.0.0.1.
- **La lista de stock no pagina.** Con los cinco SKU de la demo sobra; con un catálogo real no.
- **Las pantallas no tienen tests automáticos.** Bruno cubrirá el proxy hacia la API de
  order-service, y los flujos de §15.3 se comprueban a mano. Una regresión visual no la ve nadie
  hasta abrir la página.
- **Un contenedor más** en una pila que ya tiene diez.

## Cuándo revisitar esta decisión

- **Si la pila sale de una máquina de desarrollo:** antes, autenticación, y fuera la ruta de publicar.
- **Si el front pasa de unas pocas pantallas o necesita estado compartido:** se reconsidera B.
- **Si el catálogo supera unas decenas de SKU:** paginar o filtrar `GET /api/v1/stock`.

## Referencias

- `docs/PLAN.md` §15 (front de prueba)
- ADR-013 (administración de la DLQ sin autenticación), ADR-015 (compensación de stock), ADR-021
  (servidor web para actuator), ADR-024 (servicios en el compose)
