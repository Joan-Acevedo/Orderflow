# ADR-025 — La colección de la API es de Bruno, en YAML de OpenCollection, y espera a la saga antes de afirmar

- **Estado:** Aceptada
- **Fecha:** 2026-12-23
- **Contexto del sprint:** S4, tarea 4.8 de `docs/PLAN.md` §10 (la parte de la colección; el video va aparte)
- **Requisitos que atiende:** RF-01, RF-06, RF-09, RF-10, RF-12 (los que se ven desde la API)

## Contexto

Hoy, para tocar la API, hay dos caminos: los `curl` del README y `tools/demo/demo.sh`. La demo es un
smoke test: recorre cuatro flujos y sale con un código, pero no deja explorar. Quien quiera probar
otro importe tiene que escribir el cuerpo, la `Idempotency-Key` y el id de la orden a mano. Lo que ya
existe y condiciona la decisión:

- **La API es pequeña:** tres endpoints de órdenes, dos de administración de DLQ y el actuator, todo
  en order-service (`:8181`). Los demás servicios no tienen HTTP de negocio.
- **La API es asíncrona.** El POST responde `201` con la orden en `PENDING`, y la saga la cierra
  después: en la última corrida de la demo, `CONFIRMED` en 1153 ms. Un GET justo después del POST
  ve `PENDING`.
- **El cuerpo elige el desenlace.** El simulador de pagos decide por el importe (`.13` es
  `CARD_DECLINED`, `.77` es `INSUFFICIENT_FUNDS`), y una cantidad mayor que el stock da
  `OUT_OF_STOCK`. El motivo no está en la orden: está en el timeline (`GET /{id}/events`).
- **El POST es idempotente por clave** (RF-06). Si se repite una clave fija entre corridas, se recibe
  la orden de la corrida anterior, ya cerrada, en vez de ver una saga nueva.
- **CI todavía no levanta el compose.** El job de smoke test de RNF-11 sigue pendiente.
- **Bruno 3.1 cambió de formato.** Las colecciones nuevas se guardan en YAML de OpenCollection
  (`opencollection.yml` y un `.yml` por request). El formato `.bru` queda deprecado, con soporte
  hasta enero de 2028. La CLI actual es `@usebruno/cli` 4.4.0.
- **Presupuesto de la tarea: 1,5 h,** compartido con el video.

## Decisión

**La colección es de Bruno, en YAML de OpenCollection, y vive en `tools/bruno/`**, junto a la demo y
k6. Cubre solo la API de order-service: órdenes, idempotencia, los tres desenlaces fallidos del
simulador y del inventario, los errores de la API, la administración de DLQ y el actuator. Cada
request lleva aserciones, y la CLI corre la colección contra el compose:

```bash
cd tools/bruno && npx --yes @usebruno/cli@4.4.0 run -r --env local --exclude-tags modifica-broker
```

El replay de la DLQ es la única request que modifica el broker. Lleva la etiqueta
`modifica-broker`, y el comando la excluye: una corrida de comprobación no reprocesa mensajes
muertos.

**Las requests que esperan un desenlace sondean antes de mandarse.** Su script previo llama a
`lib/esperar.js`, que pide la orden cada 500 ms con `bru.sendRequest` hasta que llega a un estado
terminal o pasan 30 s. Después sale el GET de la request, y es esa respuesta la que se ve y la que
se comprueba. Si el plazo se agota, el GET devuelve el último estado y la aserción falla con él.

El resto:

- **Las claves de idempotencia son de la corrida.** El script previo de cada POST la genera con la
  hora y un número aleatorio, y la request que repite el POST reutiliza la misma.
- **Las órdenes piden `SKU-001`,** que siembra Flyway con 100 unidades. Solo el flujo feliz gasta
  stock: una unidad por corrida.
- **El timeline del flujo feliz deja el enlace de Jaeger** de la saga, buscado por su
  `correlationid`, en la consola y en la variable `trazaJaeger`.
- **Sandbox seguro, el de por defecto.** La colección no necesita el modo desarrollador: no importa
  paquetes de npm ni lee el disco fuera de su carpeta.

## Alternativas consideradas

### A — Postman (JSON v2.1, ejecutado con Newman)

Es la herramienta que más revisores tienen instalada, y Newman la corre en la terminal. Se descarta
por cómo queda en el repo. La colección entera es un JSON. Cada script va dentro de él como un array
de cadenas, una por línea, y la app reescribe el archivo completo al exportar. En un PR, un cambio de
una aserción se lee mal. Además, el flujo normal de Postman pasa por una cuenta y un workspace en la
nube, y la colección versionada sería una copia exportada que hay que acordarse de refrescar. Bruno
importa colecciones de Postman, así que quien venga de Postman tiene un camino.

### B — Archivos `.http` (REST Client de VS Code o el cliente HTTP de IntelliJ)

Son texto plano, y quien usa esos IDE no instala nada. Se descartan porque no hay un dialecto común.
REST Client no tiene aserciones, y los handlers en JavaScript de IntelliJ no corren en VS Code. Una
colección sin aserciones que se puedan ejecutar no puede fallar, y entonces se queda vieja en
silencio.

### C — Bruno en formato `.bru`

Es el formato con más ejemplos y el que Bruno usó hasta la 3.0. Se descarta porque Bruno lo deprecó
en la 3.1: sería escribir hoy archivos nuevos en un formato con fecha de caducidad (enero de 2028).
El YAML se lee con cualquier editor, sin un parser propio de Bruno.

### D — Esperar con `bru.runner.setNextRequest` (la request se repite a sí misma)

Es el mecanismo de bucles que documenta Bruno. Se descarta por tres motivos:

- el informe muestra la misma request una vez por vuelta;
- las vueltas intermedias no pueden llevar aserciones, porque fallarían con `PENDING`;
- fuera del runner, al pulsar *Send* en una sola request, no sondea.

Con el sondeo en el script previo, la request aparece una vez y se comporta igual en el runner y
suelta.

## Consecuencias

**Positivas**

- **La API se explora sin escribir JSON a mano.** Cambiar el importe en el cuerpo basta para ver
  otro desenlace, y las requests encadenan el id de la orden solas.
- **Cada request comprueba lo que muestra,** y las que demuestran un RF o un ADR lo nombran en
  sus docs.
- **La colección puede fallar.** Con la pila parada, o si la API cambia, `bru run` sale con un
  código distinto de cero.
- **El enlace de Jaeger sale de la propia corrida.** Es el punto de partida del video de la 4.8.

**Negativas**

- **No corre en CI.** Puede quedarse vieja si la API cambia y nadie la ejecuta. Lo mismo le pasa a
  `demo.sh`, y los dos esperan al job con el compose de RNF-11.
- **Conoce los desenlaces del simulador**, igual que `demo.sh` y `tools/k6`. Si cambian las reglas
  de `payment-service`, hay tres sitios que tocar.
- **Depende de la API de scripts de Bruno:** `bru.sendRequest`, `bru.sleep` y el `require` de
  módulos locales en el sandbox seguro. Por eso el comando fija la CLI en 4.4.0. La app de escritorio
  no se puede fijar desde el repo.
- **Gasta stock de `SKU-001`,** una unidad por corrida. Tras unas cien corridas (menos si se usó a
  mano), el flujo feliz acaba en `OUT_OF_STOCK`. La colección no puede reponerlo, porque no toca la
  base, y `docker compose down -v` lo resetea.
- **El replay modifica el broker.** Devuelve el primer mensaje de la DLQ a su cola de trabajo, se
  haya arreglado la causa o no. Si es un mensaje envenenado de la demo, vuelve a la DLQ al primer
  intento. El comando lo excluye, pero en la app corre con el resto si no se filtra la etiqueta.
- **El peek de las DLQ suele salir vacío.** Los envenenados solo los publica la demo, y los demás
  mensajes muertos necesitan un fallo: un importe por encima de 5000, que agota los escalones, o
  una caída. Con la DLQ vacía, el test del diagnóstico no se registra.
- **Hay que instalar algo:** la app de Bruno, o Node para el `npx`.

## Cuándo revisitar esta decisión

- **Cuando exista el job de CI con el compose (RNF-11):** la colección corre ahí con
  `--reporter-junit`, junto a `demo.sh`.
- **Si la API gana autenticación** (ADR-013 la pide antes de desplegar): las credenciales van en un
  entorno con variables secretas, no en `environments/local.yml`.
- **Si Bruno cambia la API de scripts o el formato:** se fija la versión que funciona y se escribe
  aquí el motivo.

## Referencias

- `docs/PLAN.md` §10 tarea 4.8, §13 (definición de terminado)
- ADR-013 (replay de la DLQ), ADR-023 (los desenlaces del simulador en la carga), ADR-024 (la demo
  contra las imágenes)
- <https://docs.usebruno.com/opencollection-yaml/overview>
- <https://blog.usebruno.com/making-yaml-the-default-in-bruno-v3.1>
- <https://docs.usebruno.com/bru-cli/overview>
