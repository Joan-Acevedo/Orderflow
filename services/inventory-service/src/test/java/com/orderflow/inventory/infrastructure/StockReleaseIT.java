package com.orderflow.inventory.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestConstructor;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.JsonNode;
import com.orderflow.events.EventData;
import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.InventoryReleasedV1;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.events.PaymentFailedV1;
import com.orderflow.events.Ulid;
import com.orderflow.inventory.domain.StockMismatchException;
import com.orderflow.messaging.dlq.DeadLetterPublisher;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.testing.AbstractIntegrationTest;
import com.orderflow.testing.AmqpProbe;
import com.orderflow.testing.OutboxProbe;

/**
 * RF-09, la mitad de la compensación que vive en inventario: llega {@code payment.failed.v1} por
 * la cola real y el stock apartado vuelve al disponible, la reserva queda {@code RELEASED} y
 * {@code inventory.released.v1} queda en el outbox, todo en una transacción.
 *
 * <p>Lo que se prueba sobre todo es la idempotencia por orden (ADR-015), que es la capa que
 * {@code DuplicateDeliveryIT} no cubre: una segunda liberación con <b>otro</b> message_id pasa el
 * filtro de {@code processed_message}, y lo único que impide devolver el stock dos veces es el
 * estado de la reserva y su cerrojo.
 *
 * <p>Las reservas se crean por el camino real ({@code order.created.v1}) y no con un INSERT: así
 * se prueba también que la liberación entiende el jsonb de líneas que escribe la reserva.
 *
 * <p>El publicador del outbox está apagado, como en {@code InventoryReservationIT}: los eventos se
 * quedan en la tabla y el test mira lo que comiteó la transacción.
 */
@SpringBootTest(properties = "orderflow.outbox.publisher.enabled=false")
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class StockReleaseIT extends AbstractIntegrationTest {

    private static final String CONSUMER = "inventory.order-created";
    private static final String COLA = OrderflowTopology.QUEUE_INVENTORY_ORDER_CREATED;
    private static final String DLQ = OrderflowTopology.deadLetterQueueOf(COLA);
    private static final Duration ESPERA = Duration.ofSeconds(20);

    private final RabbitTemplate rabbit;
    private final JdbcTemplate jdbc;
    private final RabbitAdmin admin;
    private final OutboxProbe outbox;
    private final AmqpProbe amqp;

    StockReleaseIT(RabbitTemplate rabbit, JdbcTemplate jdbc) {
        this.rabbit = rabbit;
        this.jdbc = jdbc;
        this.admin = new RabbitAdmin(rabbit.getConnectionFactory());
        this.outbox = new OutboxProbe(jdbc);
        this.amqp = new AmqpProbe(rabbit);
    }

    @BeforeEach
    void estadoLimpio() {
        admin.purgeQueue(COLA);
        admin.purgeQueue(DLQ);
        jdbc.update("DELETE FROM stock_reservation");
        jdbc.update("DELETE FROM outbox_event");
        jdbc.update("DELETE FROM processed_message");
    }

    // ---------- tests ----------

    @Test
    void paymentFailed_conReservaActiva_devuelveElStockYDejaInventoryReleasedEnElOutbox() {
        String sku = unSkuNuevo(10);
        UUID orderId = UUID.randomUUID();
        EventEnvelope<OrderCreatedV1> orden = reservar(orderId, sku, 3);
        assertThat(stock(sku)).containsEntry("available", 7).containsEntry("reserved", 3);
        EventEnvelope<PaymentFailedV1> pago = pagoFallido(orden, PaymentFailedV1.Reason.CARD_DECLINED);

        publicar(pago);

        JsonNode evento = esperarEventoEnOutbox(orderId, InventoryReleasedV1.TYPE);
        assertThat(stock(sku))
                .as("el stock vuelve entero: lo apartado regresa al disponible")
                .containsEntry("available", 10)
                .containsEntry("reserved", 0);
        Map<String, Object> reserva =
                jdbc.queryForMap("SELECT id, status, released_at FROM stock_reservation WHERE order_id = ?", orderId);
        assertThat(reserva).containsEntry("status", "RELEASED");
        assertThat(reserva.get("released_at")).isNotNull();

        JsonNode data = evento.get("data");
        assertThat(data.get("orderId").asText()).isEqualTo(orderId.toString());
        assertThat(data.get("reservationId").asText())
                .isEqualTo(reserva.get("id").toString());
        // el motivo es el del cobro: order-service lo copia tal cual a order.cancelled.v1 (ADR-015)
        assertThat(data.get("reason").asText()).isEqualTo("CARD_DECLINED");
        // la liberación sigue en la misma saga y cuelga del pago que la provocó
        assertThat(evento.get("correlationid").asText()).isEqualTo(orden.correlationId());
        assertThat(evento.get("causationid").asText()).isEqualTo(pago.id());
        assertThat(evento.get("traceparent").asText()).isEqualTo(pago.traceparent());
        assertThat(marcado(pago.id())).isTrue();
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void paymentFailedConOtroMessageId_sobreUnaReservaYaLiberada_esUnNoOpConAckYSinSegundoEvento() {
        String sku = unSkuNuevo(10);
        UUID orderId = UUID.randomUUID();
        EventEnvelope<OrderCreatedV1> orden = reservar(orderId, sku, 3);
        publicar(pagoFallido(orden, PaymentFailedV1.Reason.CARD_DECLINED));
        esperarEventoEnOutbox(orderId, InventoryReleasedV1.TYPE);

        // otro id: processed_message no lo reconoce y el efecto entra en la transacción. Es lo que
        // pasará con el timeout de saga de la 3.7, o con una marca purgada por retención
        EventEnvelope<PaymentFailedV1> segundo = pagoFallido(orden, PaymentFailedV1.Reason.INSUFFICIENT_FUNDS);
        publicar(segundo);

        // la marca comitea: el no-op es un desenlace correcto, no un fallo que reintentar
        Awaitility.await("el segundo payment.failed.v1 queda procesado")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(250))
                .until(() -> marcado(segundo.id()));
        assertThat(stock(sku))
                .as("el stock no se devuelve dos veces")
                .containsEntry("available", 10)
                .containsEntry("reserved", 0);
        assertThat(eventosDe(orderId, InventoryReleasedV1.TYPE))
                .as("un solo inventory.released.v1: el primero ya salió con la liberación")
                .singleElement()
                .satisfies(evento -> assertThat(evento.get("data").get("reason").asText())
                        .as("gana el primer motivo")
                        .isEqualTo("CARD_DECLINED"));
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void variasLiberacionesDeLaMismaOrdenALaVez_devuelvenElStockUnaSolaVezSinTocarElDeOtraOrden() throws Exception {
        // Las dos órdenes comparten SKU a propósito. Si dos liberaciones de A leyeran la reserva
        // activa a la vez, la segunda encontraría en `reserved` las 4 unidades de B y se llevaría 3:
        // el CHECK (reserved >= 0) no lo impide, y el almacén quedaría descuadrado sin un error.
        String sku = unSkuNuevo(100);
        UUID ordenA = UUID.randomUUID();
        EventEnvelope<OrderCreatedV1> a = reservar(ordenA, sku, 3);
        reservar(UUID.randomUUID(), sku, 4);
        assertThat(stock(sku)).containsEntry("available", 93).containsEntry("reserved", 7);

        List<EventEnvelope<PaymentFailedV1>> pagos = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            pagos.add(pagoFallido(a, PaymentFailedV1.Reason.CARD_DECLINED));
        }
        publicarEnParalelo(pagos);

        Awaitility.await("las %d liberaciones quedan procesadas".formatted(pagos.size()))
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(250))
                .until(() -> pagos.stream().allMatch(pago -> marcado(pago.id())));
        assertThat(stock(sku))
                .as("A devuelve sus 3 una sola vez y las 4 de B siguen apartadas")
                .containsEntry("available", 96)
                .containsEntry("reserved", 4);
        assertThat(eventosDe(ordenA, InventoryReleasedV1.TYPE)).hasSize(1);
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void paymentFailed_deUnaOrdenSinReserva_vaALaDlqAlPrimerIntento() {
        UUID orderId = UUID.randomUUID();
        EventEnvelope<PaymentFailedV1> pago = EventEnvelope.of(
                "/orderflow/test",
                "order/" + orderId,
                new PaymentFailedV1(orderId, PaymentFailedV1.Reason.CARD_DECLINED, false),
                null,
                null,
                null);

        publicar(pago);

        // Causalmente imposible: el cobro solo existe si hubo reserva. Esperar no la va a crear, y
        // un ack silencioso dejaría la orden en COMPENSATING sin que nada avisara (ADR-015)
        amqp.awaitDeadLetteredAtFirstAttempt(DLQ, pago.id(), "permanent", ESPERA);
        assertThat(marcado(pago.id())).isFalse();
        assertThat(eventosDe(orderId, InventoryReleasedV1.TYPE)).isEmpty();
    }

    @Test
    void paymentFailed_conElAlmacenDescuadrado_vaALaDlqAlPrimerIntentoSinTocarNada() {
        String sku = unSkuNuevo(10);
        UUID orderId = UUID.randomUUID();
        EventEnvelope<OrderCreatedV1> orden = reservar(orderId, sku, 3);
        // Una corrección a mano que deja `reserved` por debajo de lo que la reserva dice apartar
        jdbc.update("UPDATE stock_item SET reserved = 1 WHERE sku = ?", sku);
        EventEnvelope<PaymentFailedV1> pago = pagoFallido(orden, PaymentFailedV1.Reason.CARD_DECLINED);

        publicar(pago);

        // Con las filas bloqueadas, lo leído es lo que hay: reintentar no lo arregla. Como
        // transitorio pasaría por los cuatro escalones y llegaría como retries-exhausted (ADR-015)
        Message muerto = amqp.awaitDeadLetteredAtFirstAttempt(DLQ, pago.id(), "permanent", ESPERA);
        assertThat(muerto.getMessageProperties().<Object>getHeader(DeadLetterPublisher.HEADER_EXCEPTION_CLASS))
                .as("el diagnóstico apunta a la causa raíz, no al envoltorio")
                .isEqualTo(StockMismatchException.class.getName());
        assertThat(stock(sku)).containsEntry("available", 7).containsEntry("reserved", 1);
        assertThat(jdbc.queryForObject(
                        "SELECT status FROM stock_reservation WHERE order_id = ?", String.class, orderId))
                .isEqualTo("RESERVED");
        assertThat(eventosDe(orderId, InventoryReleasedV1.TYPE)).isEmpty();
        assertThat(marcado(pago.id())).isFalse();
    }

    // ---------- fixtures ----------

    private String unSkuNuevo(int disponible) {
        String sku = "SKU-REL-" + UUID.randomUUID().toString().substring(0, 8);
        jdbc.update("INSERT INTO stock_item (sku, available, reserved) VALUES (?, ?, 0)", sku, disponible);
        return sku;
    }

    /** Reserva por el camino real y espera a que comitee. */
    private EventEnvelope<OrderCreatedV1> reservar(UUID orderId, String sku, int qty) {
        OrderCreatedV1 data = new OrderCreatedV1(
                orderId,
                UUID.randomUUID(),
                List.of(new OrderCreatedV1.Line(sku, qty, new BigDecimal("10.00"))),
                new BigDecimal("10.00").multiply(BigDecimal.valueOf(qty)),
                "EUR");
        EventEnvelope<OrderCreatedV1> orden =
                EventEnvelope.of("/orderflow/test", "order/" + orderId, data, null, null, "00-trazaorden-01");
        publicar(orden);
        esperarEventoEnOutbox(orderId, InventoryReservedV1.TYPE);
        return orden;
    }

    /** El payment.failed.v1 que emitiría payment-service, en la misma saga que la orden. */
    private static EventEnvelope<PaymentFailedV1> pagoFallido(
            EventEnvelope<OrderCreatedV1> orden, PaymentFailedV1.Reason reason) {
        UUID orderId = orden.data().orderId();
        return EventEnvelope.of(
                "/orderflow/test",
                "order/" + orderId,
                new PaymentFailedV1(orderId, reason, false),
                orden.correlationId(),
                // la causación sería el inventory.reserved.v1, que aquí no se llega a publicar
                Ulid.generate(),
                "00-trazapago-01");
    }

    /** Publica al exchange de negocio igual que lo haría el publicador del outbox. */
    private <T extends EventData> void publicar(EventEnvelope<T> sobre) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setMessageId(sobre.id());
        props.setType(sobre.type());
        rabbit.send(
                OrderflowTopology.EXCHANGE_EVENTS,
                sobre.type(),
                new Message(EventJson.toJson(sobre).getBytes(StandardCharsets.UTF_8), props));
    }

    /**
     * Suelta las publicaciones a la vez. El consumidor tiene concurrencia real (la de
     * {@code application.yml}), así que varios hilos compiten por la misma reserva.
     */
    private void publicarEnParalelo(List<EventEnvelope<PaymentFailedV1>> sobres) throws Exception {
        CountDownLatch salida = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(sobres.size())) {
            List<Future<?>> lanzadas = new ArrayList<>();
            for (EventEnvelope<PaymentFailedV1> sobre : sobres) {
                lanzadas.add(pool.submit(() -> {
                    salida.await();
                    publicar(sobre);
                    return null;
                }));
            }
            salida.countDown();
            for (Future<?> lanzada : lanzadas) {
                lanzada.get();
            }
        }
    }

    // ---------- consultas ----------

    private Map<String, Object> stock(String sku) {
        return jdbc.queryForMap("SELECT available, reserved FROM stock_item WHERE sku = ?", sku);
    }

    private List<JsonNode> eventosDe(UUID orderId, String type) {
        return outbox.rowsOf(orderId.toString()).stream()
                .filter(fila -> type.equals(fila.get("event_type")))
                .map(fila -> leerJson(fila.get("payload").toString()))
                .toList();
    }

    private JsonNode esperarEventoEnOutbox(UUID orderId, String type) {
        Awaitility.await("evento " + type + " en el outbox de la orden " + orderId)
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> assertThat(eventosDe(orderId, type))
                        .as("filas de outbox de la orden: %s", outbox.rowsOf(orderId.toString()))
                        .isNotEmpty());
        return eventosDe(orderId, type).get(0);
    }

    private static JsonNode leerJson(String json) {
        try {
            return EventJson.mapper().readTree(json);
        } catch (JacksonException e) {
            throw new AssertionError("JSON ilegible: " + json, e);
        }
    }

    private boolean marcado(String messageId) {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM processed_message WHERE consumer_name = ? AND message_id = ?",
                Integer.class,
                CONSUMER,
                messageId);
        return n != null && n == 1;
    }

    private int enLaDlq() {
        QueueInformation info = admin.getQueueInfo(DLQ);
        assertThat(info)
                .as("la DLQ %s no existe: la topología no se declaró", DLQ)
                .isNotNull();
        return info.getMessageCount();
    }
}
