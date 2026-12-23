# ADR-023 — La carga se mide con k6 en modelo abierto, y cuenta como sostenida solo si la saga se pone al día

- **Estado:** Aceptada
- **Fecha:** 2026-12-23
- **Contexto del sprint:** S4, tarea 4.5 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RNF-05 (500 órdenes/min sostenidas), RNF-06 (p95 del POST)

## Contexto

RNF-05 pide 500 órdenes por minuto sostenidas: unas 8,3 por segundo. ADR-001 dimensionó el broker
para eso, a unos 35 mensajes por segundo con los 4 eventos de cada saga. RNF-06 pide el p95 del
`POST /api/v1/orders`, pero el plan no le pone número. Lo que ya existe y condiciona la decisión:

- **El POST no dice si el sistema aguanta.** Comitea la orden, la clave de idempotencia y la fila
  del outbox, y responde 201 (invariante 1). La reserva, el cobro, el cierre y los emails van
  después, por eventos. Con los POST rápidos, las colas pueden crecer sin que el p95 se mueva.
- **El stock de demo se agota en medio minuto.** `V4__seed_stock_demo.sql` deja 260 unidades entre
  todos los SKU. A 500 órdenes/min, a partir del segundo 30 todas acabarían en `OUT_OF_STOCK`,
  sin pago. La carga mediría una saga recortada.
- **El importe elige el desenlace del cobro** (§5.3). `.13` es `CARD_DECLINED`, permanente. `.99`
  falla tres veces y pasa por 5 s + 30 s + 2 min de escalones: supera el timeout de saga, de 2 min,
  y la orden vencería. Por encima de 5000 es `GATEWAY_TIMEOUT`, que cuenta para el circuit breaker.
- **Los servicios corren en el host hasta la 4.6.** Prometheus ya raspa los cuatro cada 5 s, con
  los contadores de órdenes creadas y cerradas, la duración de la saga y el lag del outbox
  (ADR-021). RabbitMQ da la profundidad de cada cola.
- **ADR-019 dejó una pregunta para esta tarea:** si el trazado al 100 % pesa en el p95 del POST.
- **k6 va en contenedor** (§1). La imagen actual es `grafana/k6:2.4.0`.
- **Presupuesto de la tarea: 1,5 h.**

## Decisión

**k6 genera la carga en modelo abierto** (`arrival-rate`). Lanza 500 órdenes por minuto a su
ritmo, responda como responda el servidor. Una corrida tiene dos fases:

- **Calentamiento:** 1 min, de 0 a 500 órdenes/min. Fuera de los umbrales.
- **Sostenido:** 10 min a 500 órdenes/min.

La corrida **falla** (k6 termina con un código distinto de cero) si en la fase sostenida pasa
cualquiera de esto:

- el p95 del POST llega a 200 ms o más,
- más del 1 % de los POST fallan,
- k6 no consigue lanzar alguna orden a su hora (`dropped_iterations` mayor que 0).

**La corrida también falla si la saga no se pone al día.** `tools/k6/run.sh` no lanza k6 si queda
alguna orden sin cerrar en `order_db`. El script lee los contadores de Prometheus al empezar, de un
scrape posterior a esa comprobación. Al terminar, espera hasta 3 min a que todas las órdenes
creadas lleguen a un estado terminal. La corrida falla en cualquiera de estos casos:

- **la saga tarda 30 s o más en cerrar tras el último POST;**
- alguna orden se cerró por `SAGA_TIMEOUT` o `OUT_OF_STOCK`;
- llegó algún mensaje a una DLQ.

El p95 de la saga, el lag máximo del outbox y la cola de trabajo más profunda salen en el resumen
sin umbral: son para el informe.

**El umbral de cierre no estaba en la primera versión.** La revisión de la rama mostró que sin él
pasaba en verde una saga más lenta que la llegada. Bastaba con que la cola acumulada no llevara
ninguna orden a vencer (2 min) y se vaciara en menos de 3 min. Se reprodujo con payment-service a
unas 0,67 órdenes/s frente a 1/s: código 0, con 70 s de cierre y la saga con un p95 de 61 s. Una
saga sana cierra en lo que tarda un scrape fresco y una vuelta de sondeo, unos 10 s. Una que se
queda corta acumula cola durante toda la corrida y tarda más en vaciarla. A 500 órdenes/min
durante 11 min, 30 s caza cualquier déficit por encima de un ~4 %.

El resto:

- **La mezcla es determinista.** Una de cada 20 órdenes lleva un importe terminado en `.13`, así
  que la compensación también corre bajo carga. Las demás llevan importes que el simulador cobra a
  la primera.
- **La carga tiene su SKU.** Cada orden pide 1 unidad de `SKU-LOAD`. `run.sh` le repone el stock
  antes de cada corrida con `psql` en el contenedor de Postgres. Los SKU de demo y el
  historial de Flyway no se tocan.
- **k6 entra en el compose con el perfil `load`.** Así `up -d` no lo arranca y su versión se fija
  junto a la de las demás imágenes. Llega a order-service por `host.docker.internal` y a Prometheus
  por la red del compose.
- **Se corre dos veces:** con el muestreo de trazas al 100 % y al 0 %. La diferencia de p95
  responde a ADR-019.
- **Los resultados van a `docs/carga-k6.md`:** los números de las dos corridas, la máquina en la
  que se midieron y lo que no demuestran.

## Alternativas consideradas

### A — Modelo cerrado: N usuarios virtuales en bucle

Es el modo por defecto de k6 y el más fácil de escribir. Se descarta porque cada usuario espera su
respuesta antes de lanzar la siguiente: cuando el servidor se frena, la tasa baja sola y las
peticiones que no se llegaron a lanzar no cuentan en el p95. El número sale bien justo cuando el
sistema no aguanta (*coordinated omission*). Con el modelo abierto, ese frenazo sale como
`dropped_iterations`, que es un umbral.

### B — Medir solo el POST

Es la lectura literal de RNF-06 y ahorra la consulta a Prometheus. Se descarta porque el POST no
publica nada: 500 POST por minuto respondidos en 30 ms, con la cola de pagos creciendo y las
órdenes venciendo, pasaría en verde. El repo existe para demostrar la mensajería, y "sostenidas"
tiene que incluirla.

### C — Seguir cada orden desde k6 con `GET /api/v1/orders/{id}`

Daría la duración de la saga vista desde el cliente, orden a orden. Se descarta porque duplica las
peticiones contra el mismo servicio que se está midiendo y deja a cada usuario virtual ocupado
mientras sondea, así que hacen falta más. Los contadores que necesita la comprobación ya están en
Prometheus.

### D — Stock de carga por migración Flyway

Una `V5__` en inventory-service con `SKU-LOAD` y un millón de unidades. Es reproducible sin `psql`.
Se descarta porque mete un dato de prueba de carga en el historial inmutable del servicio
(invariante 7) y no permite reponer: cada corrida empezaría con otro stock. Tampoco hay API de
inventario, y crear una solo para la carga sería código de producción al servicio de un test.

## Consecuencias

**Positivas**

- **"Sostenidas" se puede comprobar:** el ritmo de llegada, la latencia del POST, los errores y el
  cierre de la saga tienen umbral, y la corrida puede fallar por cualquiera de ellos.
- **La compensación también corre bajo carga**, con un 5 % de órdenes rechazadas que liberan stock.
- **ADR-019 recibe una medición**, no una suposición, para decidir el muestreo.
- **Cada corrida parte del mismo stock**, y ninguna se come el stock de la demo.

**Negativas**

- **El umbral de cierre no ve un déficit de menos de un ~4 %.** Esa cola tarda menos de 30 s en
  vaciarse al final de una corrida de 11 min. Tampoco ve uno que solo aparezca después de los
  10 min: eso es una corrida de remojo.
- **La comprobación de la saga depende de contadores de proceso.** Si order-service se reinicia
  durante la corrida, sus contadores vuelven a 0 y la comprobación falla: la corrida falla aunque
  el sistema aguante, nunca pasa sin que aguante. Los contadores tampoco ven las órdenes creadas
  antes de arrancar el proceso, así que no sirven para comprobar el reposo. En la primera prueba de
  humo, el timeout venció durante la corrida una orden anterior al arranque, y salieron 66 cierres
  para 65 órdenes creadas. Por eso el reposo se comprueba con un `SELECT` en `order_db`.
- **Nadie más puede crear órdenes durante la corrida.** Los contadores son de todo el servicio:
  una orden ajena se mezclaría con las de la carga.
- **`run.sh` lee `order_db` y escribe `inventory_db` como superusuario, desde fuera de los
  servicios.** Es una herramienta de prueba, como el envejecimiento por SQL de `SagaTimeoutIT`,
  pero se salta el usuario por servicio de ADR-007. Ningún servicio lo hace (invariante 5).
- **Los números son de un portátil.** k6, los cuatro servicios, Postgres, RabbitMQ, Jaeger,
  Prometheus y Grafana compiten por la misma CPU, con Docker Desktop en Windows. Sirven para
  comparar corridas y para afirmar que se cumple RNF-05 en esta máquina, no como capacidad de
  producción.
- **200 ms es un número elegido.** No sale de un SLO de negocio: es un límite holgado para un
  INSERT en tres tablas en local, pensado para que una regresión clara lo cruce.
- **La mezcla no ejercita reintentos ni el circuit breaker bajo carga.** `.99` y los importes por
  encima de 5000 se dejan fuera a propósito: meterían vencimientos y aperturas de circuito que no
  son lo que mide esta prueba.
- **No corre en CI.** Una corrida dura unos 15 min, los servicios no tienen imagen hasta la 4.6, y
  un runner compartido daría otros números en cada ejecución.

## Cuándo revisitar esta decisión

- **Con las imágenes de la 4.6:** k6 apunta a `order-service:8181` en la red del compose y
  `host.docker.internal` desaparece.
- **Si el p95 se acerca a 200 ms o la saga no se pone al día:** primero se perfila (pool de
  Hikari, concurrencia de los listeners, lote del outbox). El umbral solo se sube con el motivo
  escrito aquí.
- **Si se quiere medir la resiliencia bajo carga:** un escenario aparte con `.99` y
  `GATEWAY_TIMEOUT`, con sus propios umbrales de vencimientos.
- **Si una corrida de 10 min deja de ser representativa** (fugas de memoria o crecimiento lento de
  colas): una corrida de remojo de una hora.

## Referencias

- `docs/PLAN.md` §7.1 (pirámide), §10 tarea 4.5, §11 (RNF-05 y RNF-06)
- ADR-001 (volumen objetivo), ADR-019 (muestreo de trazas), ADR-021 (métricas de la saga)
- <https://grafana.com/docs/k6/latest/using-k6/scenarios/concepts/open-vs-closed/>
- <https://grafana.com/docs/k6/latest/using-k6/thresholds/>
