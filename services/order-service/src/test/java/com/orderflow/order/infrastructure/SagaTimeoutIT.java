package com.orderflow.order.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestConstructor;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.JsonNode;
import com.orderflow.events.EventData;
import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.InventoryReleasedV1;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.OrderCancelledV1;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.events.OrderTimedOutV1;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.order.application.SagaTimeoutService;
import com.orderflow.order.application.SagaTimeoutSweeper;
import com.orderflow.order.infrastructure.scheduling.SagaTimeoutJob;
import com.orderflow.testing.AbstractIntegrationTest;
import com.orderflow.testing.OutboxProbe;

/**
 * RF-11: una orden parada en {@code PENDING} o {@code INVENTORY_RESERVED} vence sola, y el
 * vencimiento sale por el outbox para que inventario devuelva el stock (ADR-016).
 *
 * <p>El job está encendido en este contexto (el perfil {@code it} lo apaga) y se cierra al acabar
 * la clase. Si siguiera vivo, vencería órdenes de las clases que vienen detrás.
 *
 * <p>Por defecto el cerrojo de ShedLock lo tiene "otra réplica". Así el barrido programado no
 * corre y los tests que llaman al barrido a mano son deterministas. Los que prueban el job lo
 * sueltan. El publicador del outbox está apagado: se asierta sobre lo que comiteó la transacción.
 *
 * <p>Para dejar una orden parada no se espera dos minutos. Se retrasa su {@code status_changed_at}
 * con SQL, y el umbral es el de producción.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "orderflow.outbox.publisher.enabled=false",
            "orderflow.saga.timeout.enabled=true",
            "orderflow.saga.timeout.poll-interval=200ms",
            "orderflow.saga.timeout.lock-at-least-for=PT0S"
        })
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class SagaTimeoutIT extends AbstractIntegrationTest {

    private static final Duration ESPERA = Duration.ofSeconds(20);
    private static final Duration UMBRAL = Duration.ofMinutes(2);
    private static final String OTRA_REPLICA = "otra-replica";

    private final TestRestTemplate http;
    private final RabbitTemplate rabbit;
    private final JdbcTemplate jdbc;
    private final OutboxProbe outbox;
    private final SagaTimeoutService timeouts;
    private final SagaTimeoutSweeper sweeper;

    SagaTimeoutIT(
            TestRestTemplate http,
            RabbitTemplate rabbit,
            JdbcTemplate jdbc,
            SagaTimeoutService timeouts,
            SagaTimeoutSweeper sweeper) {
        this.http = http;
        this.rabbit = rabbit;
        this.jdbc = jdbc;
        this.outbox = new OutboxProbe(jdbc);
        this.timeouts = timeouts;
        this.sweeper = sweeper;
    }

    /**
     * Toma el cerrojo como lo haría otra réplica: solo cuando está libre. Pisarlo en mitad de un
     * barrido no serviría, porque al acabar ShedLock lo suelta sin mirar quién lo tiene ({@code
     * UPDATE … WHERE name = ?}). Y la fila no se borra nunca: el proveedor recuerda que la creó y
     * desde entonces solo intenta un {@code UPDATE}, que sin fila no toma el cerrojo jamás.
     *
     * <p>Las horas salen de la JVM, como las de ShedLock, y no del {@code now()} de Postgres. El
     * reloj del contenedor puede ir retrasado (en Docker Desktop, tras suspender el equipo) y el
     * cerrojo parecería tomado para siempre.
     */
    @BeforeEach
    void elCerrojoLoTieneOtraReplica() {
        jdbc.update(
                "INSERT INTO shedlock (name, lock_until, locked_at, locked_by) VALUES (?, ?, ?, ?) "
                        + "ON CONFLICT (name) DO NOTHING",
                SagaTimeoutJob.LOCK_NAME,
                hace(Duration.ofSeconds(1)),
                hace(Duration.ZERO),
                OTRA_REPLICA);
        Awaitility.await("otra réplica toma el cerrojo entre dos barridos")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(50))
                .until(() -> jdbc.update(
                                "UPDATE shedlock SET lock_until = ?, locked_at = ?, locked_by = ? "
                                        + "WHERE name = ? AND lock_until <= ?",
                                hace(Duration.ofHours(-1)),
                                hace(Duration.ZERO),
                                OTRA_REPLICA,
                                SagaTimeoutJob.LOCK_NAME,
                                hace(Duration.ZERO))
                        == 1);
    }

    /** La otra réplica acaba, o muere y su cerrojo caduca. */
    @AfterEach
    void soltarElCerrojo() {
        jdbc.update(
                "UPDATE shedlock SET lock_until = ? WHERE name = ?",
                hace(Duration.ofSeconds(1)),
                SagaTimeoutJob.LOCK_NAME);
    }

    // ---------- el barrido ----------

    @Test
    void barrido_ordenEnPendingParadaMasDelUmbral_seCancelaYEmiteVencimientoYCancelacion() {
        UUID parada = crearOrden();
        retrasar(parada, Duration.ofMinutes(10));
        UUID reciente = crearOrden();

        sweeper.sweep(Instant.now().minus(UMBRAL), 100);

        assertThat(estadoDe(parada)).isEqualTo("CANCELLED");
        assertThat(estadoDe(reciente))
                .as("una orden dentro del umbral no se toca")
                .isEqualTo("PENDING");
        assertThat(tiposEnOutbox(reciente)).containsExactly(OrderCreatedV1.TYPE);

        // PENDING no apartó nada que esperar: la orden se cierra ya, y el vencimiento sale igual
        // para que inventario no reserve si el order.created.v1 todavía no le ha llegado
        assertThat(tiposEnOutbox(parada))
                .containsExactlyInAnyOrder(OrderCreatedV1.TYPE, OrderTimedOutV1.TYPE, OrderCancelledV1.TYPE);
        JsonNode vencimiento = eventoEnOutbox(parada, OrderTimedOutV1.TYPE);
        JsonNode cancelacion = eventoEnOutbox(parada, OrderCancelledV1.TYPE);
        assertThat(vencimiento.get("data").get("orderId").asText()).isEqualTo(parada.toString());
        assertThat(cancelacion.get("data").get("reason").asText()).isEqualTo(OrderTimedOutV1.REASON);
        // los dos siguen en la saga de la orden, y la cancelación cuelga del vencimiento
        assertThat(vencimiento.get("correlationid").asText()).isEqualTo(correlacionDe(parada));
        assertThat(cancelacion.get("correlationid").asText()).isEqualTo(correlacionDe(parada));
        assertThat(cancelacion.get("causationid").asText())
                .isEqualTo(vencimiento.get("id").asText());

        assertThat(resumenDelTimeline(parada)).containsExactly("order.timed_out.v1:PENDING→CANCELLED:APPLIED");
    }

    @Test
    void barrido_ordenEnInventoryReservedParada_pasaACompensatingYLaLiberacionLaCancela() {
        UUID orderId = crearOrden();
        publicar(orderId, reservaDe(orderId));
        esperarEstado(orderId, "INVENTORY_RESERVED");
        retrasar(orderId, Duration.ofMinutes(10));

        sweeper.sweep(Instant.now().minus(UMBRAL), 100);

        // Hay stock apartado: la orden no se cierra hasta que inventario lo devuelva, igual que
        // tras un pago fallido. Solo sale el vencimiento, que es lo que se lo pide
        assertThat(estadoDe(orderId)).isEqualTo("COMPENSATING");
        assertThat(tiposEnOutbox(orderId)).containsExactlyInAnyOrder(OrderCreatedV1.TYPE, OrderTimedOutV1.TYPE);

        // inventario libera con el motivo del timeout, y la saga lo copia a la cancelación
        publicar(orderId, new InventoryReleasedV1(orderId, UUID.randomUUID(), OrderTimedOutV1.REASON));
        esperarEstado(orderId, "CANCELLED");

        assertThat(eventoEnOutbox(orderId, OrderCancelledV1.TYPE)
                        .get("data")
                        .get("reason")
                        .asText())
                .isEqualTo(OrderTimedOutV1.REASON);
        assertThat(resumenDelTimeline(orderId))
                .containsExactly(
                        "inventory.reserved.v1:PENDING→INVENTORY_RESERVED:APPLIED",
                        "order.timed_out.v1:INVENTORY_RESERVED→COMPENSATING:APPLIED",
                        "inventory.released.v1:COMPENSATING→CANCELLED:APPLIED");
    }

    @Test
    void expire_ordenQueUnEventoMovioDespuesDelCorte_noSeVenceNiEmiteNada() {
        UUID orderId = crearOrden();
        // El barrido calculó su corte con la orden aún en PENDING y la eligió. Antes de que tomara
        // el cerrojo, llegó la reserva y la movió
        Instant corte = Instant.now();
        publicar(orderId, reservaDe(orderId));
        esperarEstado(orderId, "INVENTORY_RESERVED");

        boolean vencida = timeouts.expire(orderId, corte);

        // La orden avanzó: la saga no está parada y vencerla cancelaría una orden viva
        assertThat(vencida).isFalse();
        assertThat(estadoDe(orderId)).isEqualTo("INVENTORY_RESERVED");
        assertThat(tiposEnOutbox(orderId)).containsExactly(OrderCreatedV1.TYPE);
        assertThat(resumenDelTimeline(orderId))
                .containsExactly("inventory.reserved.v1:PENDING→INVENTORY_RESERVED:APPLIED");
    }

    @Test
    void expire_variosBarridosALaVezSobreLaMismaOrden_laVencenUnaSolaVez() throws Exception {
        // Lo que pasaría si dos réplicas barrieran a la vez: el cerrojo de ShedLock caducó en mitad
        // de un barrido, o se tomó con los relojes desfasados. La corrección no depende de ShedLock
        UUID orderId = crearOrden();
        retrasar(orderId, Duration.ofMinutes(10));
        Instant corte = Instant.now().minus(UMBRAL);

        List<Boolean> resultados = enParalelo(8, () -> timeouts.expire(orderId, corte));

        assertThat(resultados)
                .as("solo uno vence la orden; los demás esperan al cerrojo y la encuentran cancelada")
                .containsOnlyOnce(true);
        assertThat(estadoDe(orderId)).isEqualTo("CANCELLED");
        assertThat(tiposEnOutbox(orderId))
                .containsExactlyInAnyOrder(OrderCreatedV1.TYPE, OrderTimedOutV1.TYPE, OrderCancelledV1.TYPE);
        assertThat(resumenDelTimeline(orderId)).hasSize(1);
    }

    // ---------- el job programado y ShedLock ----------

    @Test
    void job_conElCerrojoEnOtraReplica_noBarreHastaQueSeSuelta() {
        UUID orderId = crearOrden();
        retrasar(orderId, Duration.ofMinutes(10));

        // El job intenta barrer cada 200 ms, unas diez veces en esta ventana. Si @SchedulerLock no
        // estuviera cableado, vencería la orden en el primer intento
        Awaitility.await("la orden sigue parada mientras otra réplica tiene el cerrojo")
                .during(Duration.ofSeconds(2))
                .atMost(Duration.ofSeconds(3))
                .pollInterval(Duration.ofMillis(100))
                .until(() -> "PENDING".equals(estadoDe(orderId)));

        // La otra réplica termina (o muere y su cerrojo caduca)
        soltarElCerrojo();

        esperarEstado(orderId, "CANCELLED");
        // El job tomó el cerrojo con su propio nombre: la fila es de ShedLock, no del test
        assertThat(jdbc.queryForObject(
                        "SELECT locked_by FROM shedlock WHERE name = ?", String.class, SagaTimeoutJob.LOCK_NAME))
                .isNotEqualTo(OTRA_REPLICA);
    }

    // ---------- fixtures ----------

    /** Crea una orden real por la API: es la única forma legítima de que exista. */
    private UUID crearOrden() {
        HttpHeaders headers = new HttpHeaders();
        headers.add("Idempotency-Key", UUID.randomUUID().toString());
        Map<String, Object> cuerpo = Map.of(
                "customerId", UUID.randomUUID().toString(),
                "currency", "EUR",
                "lines", List.of(Map.of("sku", "SKU-TIMEOUT", "qty", 2, "unitPrice", 15.50)));
        ResponseEntity<String> respuesta =
                http.exchange("/api/v1/orders", HttpMethod.POST, new HttpEntity<>(cuerpo, headers), String.class);
        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return UUID.fromString(leerJson(respuesta.getBody()).get("id").asText());
    }

    /**
     * Hace que la última transición de la orden parezca de hace {@code tiempo}. Con la hora de la
     * JVM, que es con la que el barrido calcula el corte.
     */
    private void retrasar(UUID orderId, Duration tiempo) {
        jdbc.update("UPDATE orders SET status_changed_at = ? WHERE id = ?", hace(tiempo), orderId);
    }

    /** Un instante de la JVM, hace {@code tiempo} (negativo: en el futuro), listo para JDBC. */
    private static Timestamp hace(Duration tiempo) {
        return Timestamp.from(Instant.now().minus(tiempo));
    }

    private <T extends EventData> void publicar(UUID orderId, T data) {
        EventEnvelope<T> sobre =
                EventEnvelope.of("/orderflow/test", "order/" + orderId, data, correlacionDe(orderId), null, null);
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setMessageId(sobre.id());
        props.setType(sobre.type());
        rabbit.send(
                OrderflowTopology.EXCHANGE_EVENTS,
                sobre.type(),
                new Message(EventJson.toJson(sobre).getBytes(StandardCharsets.UTF_8), props));
    }

    private static InventoryReservedV1 reservaDe(UUID orderId) {
        return new InventoryReservedV1(
                orderId,
                UUID.randomUUID(),
                List.of(new InventoryReservedV1.Line("SKU-TIMEOUT", 2)),
                new BigDecimal("31.00"),
                "EUR");
    }

    private static <T> List<T> enParalelo(int hilos, Callable<T> tarea) throws Exception {
        CountDownLatch salida = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(hilos)) {
            List<Future<T>> lanzadas = new ArrayList<>();
            for (int i = 0; i < hilos; i++) {
                lanzadas.add(pool.submit(() -> {
                    salida.await();
                    return tarea.call();
                }));
            }
            salida.countDown();
            List<T> resultados = new ArrayList<>();
            for (Future<T> lanzada : lanzadas) {
                resultados.add(lanzada.get());
            }
            return resultados;
        }
    }

    // ---------- consultas ----------

    private String estadoDe(UUID orderId) {
        return jdbc.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId);
    }

    private String correlacionDe(UUID orderId) {
        return jdbc.queryForObject("SELECT correlation_id FROM orders WHERE id = ?", String.class, orderId);
    }

    private void esperarEstado(UUID orderId, String esperado) {
        Awaitility.await("la orden " + orderId + " llega a " + esperado)
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> assertThat(estadoDe(orderId))
                        .as("timeline: %s", resumenDelTimeline(orderId))
                        .isEqualTo(esperado));
    }

    private List<String> tiposEnOutbox(UUID orderId) {
        return outbox.rowsOf(orderId.toString()).stream()
                .map(fila -> fila.get("event_type").toString())
                .toList();
    }

    private JsonNode eventoEnOutbox(UUID orderId, String type) {
        List<JsonNode> eventos = outbox.rowsOf(orderId.toString()).stream()
                .filter(fila -> type.equals(fila.get("event_type")))
                .map(fila -> leerJson(fila.get("payload").toString()))
                .toList();
        assertThat(eventos).as("%s de la orden %s en el outbox", type, orderId).hasSize(1);
        return eventos.get(0);
    }

    /** Una línea por entrada, {@code tipo:origen→destino:desenlace}, para comparar secuencias enteras. */
    private List<String> resumenDelTimeline(UUID orderId) {
        return jdbc
                .queryForList(
                        "SELECT event_type, from_status, to_status, outcome FROM order_event_log "
                                + "WHERE order_id = ? ORDER BY occurred_at, id",
                        orderId)
                .stream()
                .map(fila -> fila.get("event_type") + ":" + fila.get("from_status") + "→" + fila.get("to_status") + ":"
                        + fila.get("outcome"))
                .toList();
    }

    private static JsonNode leerJson(String json) {
        try {
            return EventJson.mapper().readTree(json);
        } catch (JacksonException e) {
            throw new AssertionError("JSON ilegible: " + json, e);
        }
    }
}
