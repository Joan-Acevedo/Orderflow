# Carga: 500 órdenes por minuto sostenidas (tarea 4.5)

OrderFlow mantuvo **500 órdenes por minuto durante 10 minutos** con un **p95 del POST de 12,7 ms**,
frente a un umbral de 200 ms. No falló ningún POST ni se quedó sin lanzar ninguna orden. **La saga
fue al ritmo**: las 5249 órdenes de la corrida ya estaban cerradas en el primer scrape de
Prometheus posterior al último POST, como mucho 6 s después. No hubo vencimientos, órdenes sin
stock ni mensajes en la DLQ.

Con el trazado apagado, el p95 del POST fue de 12,6 ms: el trazado al 100 % no pesa en el POST. En
la saga sí: con él, la saga confirmada tardó unos 65 ms más (un 16 %) en la media y en todos los
percentiles.

Esto cubre RNF-05 y RNF-06. El escenario y sus umbrales están en `tools/k6/create-orders.js`, y por
qué se mide así, en ADR-023.

## Resultados

Dos corridas el 2026-12-23 sobre el commit `7bac4da`. Cada una tiene 1 min de calentamiento, de 0 a
500 órdenes/min, y 10 min a 500 órdenes/min. Solo se diferencian en `ORDERFLOW_TRACING_SAMPLING`. La
latencia del POST es la de la fase sostenida.

| | Trazado al 100 % | Trazado al 0 % | Umbral |
|---|---|---|---|
| POST p50 / p95 / p99 | 9,9 / **12,7** / 16,4 ms | 9,8 / **12,6** / 15,8 ms | p95 < 200 ms |
| POST más lento | 90,5 ms | 42,8 ms | — |
| POST lanzados en la fase sostenida / fallidos | 5000 / 0 | 5001 / 0 | < 1 % fallidos |
| Órdenes que k6 no pudo lanzar a su hora | 0 | 0 | 0 |
| Órdenes creadas, con el calentamiento | 5249 | 5250 | — |
| Confirmadas / canceladas por `CARD_DECLINED` | 4986 / 263 | 4986 / 264 | — |
| Sin cerrar al terminar la espera | 0 | 0 | 0 |
| Cierre de la saga tras el último POST | ≤ 6 s | ≤ 3 s | < 30 s (*) |
| Vencidas / sin stock / a la DLQ | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |
| Saga confirmada: media / p50 / p95 / p99 | 0,465 / 0,465 / 0,63 / 0,70 s | 0,400 / 0,399 / 0,55 / 0,61 s | — |
| Lag máximo del outbox | 0,28 s | 0,25 s | — |
| Cola de trabajo más profunda | 0 | 0 | — |

La corrida falla si se incumple cualquier fila con umbral. Las demás son para el informe. La media
de la saga es exacta (`_sum / _count`). Los percentiles salen del histograma de Micrometer, con
cubos de unos 90 ms de ancho en esa zona.

(*) El umbral de cierre se añadió tras la revisión de la rama, después de estas dos corridas (ver
"Comprobaciones negativas"). El script de `7bac4da` medía lo mismo con una cota algo mayor: 6 s y
3 s, desde el final de la carga hasta el último informe.

## Qué dicen los números

- **RNF-05 se cumple en esta máquina, con margen.** k6 lanzó cada orden a su hora, en modelo
  abierto. Ninguna cola de trabajo tuvo un mensaje sin entregar a un consumidor en ningún scrape
  (cada 5 s), y la saga cerró en segundos tras el último POST: los consumidores vacían más rápido
  de lo que llegan los mensajes. Lo que no se ha medido es cuánto margen queda: no se buscó el
  punto de rotura.
- **RNF-06 se cumple con un p95 16 veces por debajo del umbral.** El POST solo comitea la orden,
  la clave de idempotencia y la fila del outbox (invariante 1). Que la saga corra a la vez no lo
  frena.
- **Sin trazado, la saga dura lo que suman sus esperas fijas.** Una orden confirmada pasa tres
  veces por un outbox que sondea cada 200 ms, y el simulador de pago tarda 80 ms. Eso da una media
  de unos 380 ms más el procesamiento, y la corrida al 0 % dio 400 ms. A este ritmo, no hay cola
  que sume espera.
- **El trazado al 100 % no pesa en el POST, pero añade unos 65 ms a la saga.** El p95 del POST fue
  de 12,7 ms frente a 12,6 ms. La saga confirmada se desplazó entera: media de 0,465 s frente a
  0,400 s, p95 de 0,63 s frente a 0,55 s. Hay una corrida por condición, así que no hay medida
  del ruido entre corridas, pero un desplazamiento igual en la media y en todos los percentiles,
  con unas 5000 sagas en cada una, no es ruido. ADR-019 condicionaba el muestreo al p95 del POST,
  y ese no se mueve. La demo sigue al 100 %. Fuera de la demo, el dato de la saga es otro motivo
  para bajarlo.

## Comprobaciones negativas

Una corrida que no puede fallar no prueba nada. Estas situaciones se provocaron a propósito, en
corridas cortas a 60 órdenes/min:

- **payment-service parado a mitad de la corrida:** k6 terminó con código 99. Quedaron 57 de 64
  órdenes sin cerrar.
- **Lanzar con esas 57 órdenes abiertas:** `run.sh` se negó, con código 3, antes de arrancar k6.
- **Una saga más lenta que la llegada.** payment-service se arrancó con un solo consumidor y 1,5 s
  por cobro: unas 0,67 órdenes/s frente a 1/s. Con el script de `7bac4da`, la corrida **pasó** con
  código 0: la cola llegó a 32 mensajes, la saga tuvo un p95 de 61,5 s y tardó 70 s en cerrar, pero
  ninguna orden llegó a vencer. Lo encontró la revisión de la rama. Con el umbral de cierre
  (< 30 s), la misma corrida falló con código 99, solo por ese umbral (70 s). Con payment-service
  normal, el humo pasó y la saga cerró a los 5 s.
- **Una orden de antes de arrancar order-service, vencida durante la corrida:** la primera prueba
  de humo contó 66 cierres para 65 órdenes creadas y falló. Pasó sin provocarlo, y por eso la
  comprobación de que no hay órdenes abiertas mira `order_db` y no los contadores (ADR-023).

## Cómo se midió

- **Máquina:** AMD Ryzen 5 9600X (6 núcleos, 12 hilos) y 31 GB de RAM, con Windows 11 y Docker
  Desktop: 12 CPU y 15,2 GB para su máquina virtual. k6, los servicios y la infraestructura
  comparten esa CPU.
- **Servicios:** los cuatro jars de `bootJar`, con `java -jar` en el host (JDK 21.0.11, sin flags
  de JVM) y rearrancados antes de cada corrida. Postgres 17, RabbitMQ 4.3, Jaeger, Prometheus,
  Grafana y Mailpit, del compose.
- **Cliente:** k6 2.4.0 en contenedor contra `host.docker.internal:8181`. La latencia incluye el
  reenvío de puertos de Docker Desktop.
- **Mezcla:** una orden de cada 20 lleva un importe terminado en `.13` (`CARD_DECLINED`), que pasa
  por la compensación. Las demás se cobran a la primera. Todas piden una unidad de `SKU-LOAD`.

## Cómo reproducirlo

Desde la tarea 4.6 (ADR-024), los servicios corren en el compose con su imagen, y k6 llega a
order-service por su nombre en esa red. Las cifras de arriba se midieron antes, con los servicios en
el host. Una corrida nueva mide los contenedores, con su límite de 768 MiB, y no es comparable con
ellas. La corrida que validó este camino, el 2026-12-23 y con el trazado al 100 %, salió así:

- 5251 órdenes.
- p95 del POST de 5,8 ms: k6 ya no pasa por el reenvío de puertos de Docker Desktop.
- Saga cerrada 5 s después del último POST.
- Ningún mensaje en la DLQ.
- Pico de memoria de 244 a 360 MiB por servicio, sin ningún contenedor muerto por memoria.

```bash
docker compose -f infra/docker-compose.yml up -d --build --wait
tools/k6/run.sh muestreo-100      # unos 12 min; el resumen queda en tools/k6/results/
```

Para la corrida sin trazado, los servicios se recrean con el muestreo a cero:
`ORDERFLOW_TRACING_SAMPLING=0.0 docker compose -f infra/docker-compose.yml up -d --wait`.
`run.sh` sale con el código de k6: 0 si se cumplieron todos los umbrales.

## Lo que no demuestra

- **Cuánta carga aguanta.** Se probó el objetivo, no el límite.
- **Nada de producción.** Hay una réplica de cada servicio y un portátil. Los números sirven para
  comparar corridas y para afirmar que se cumple el objetivo aquí.
- **Reintentos ni circuit breaker bajo carga.** La mezcla deja fuera `.99` y los importes por
  encima de 5000 (ADR-023).
- **Fugas lentas.** Diez minutos no muestran una cola que crece un mensaje por hora.
- **La latencia de un cliente real**, que añadiría la red.
