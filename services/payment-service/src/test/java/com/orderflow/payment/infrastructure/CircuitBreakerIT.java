package com.orderflow.payment.infrastructure;

import static com.orderflow.payment.infrastructure.gateway.CircuitBreakingPaymentGateway.CIRCUIT_BREAKER;
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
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

import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.PaymentSucceededV1;
import com.orderflow.messaging.retry.RetryProperties;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.payment.application.GatewayUnavailableException;
import com.orderflow.testing.AbstractIntegrationTest;
import com.orderflow.testing.AmqpProbe;
import com.orderflow.testing.OutboxProbe;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * El circuit breaker del gateway (docs/PLAN.md §5.3, ADR-014) con la configuración real de
 * application.yml, a través de la cola real: qué lo abre, qué no, qué pasa con un mensaje que llega
 * con el circuito abierto y qué dice la métrica de estado.
 *
 * <p>Comparte contexto de Spring con {@code PaymentSimulatorIT} y {@code RetryAndDlqIT} a propósito,
 * con las mismas properties. El circuito vive en el contexto: si este test tuviera el suyo, los dos
 * consumirían de la misma cola y cada mensaje lo procesaría uno u otro circuito al azar. Por eso
 * también se cierra antes y después de cada test: los demás IT cuentan con encontrarlo cerrado.
 *
 * <p>Los escalones del perfil {@code it} suman 1 s y el circuito espera 10 s en OPEN, así que un
 * mensaje rechazado agota sus reintentos antes de que el circuito pase a HALF_OPEN. Eso es lo que
 * hace deterministas los tests con el circuito abierto.
 */
@SpringBootTest(
        properties = {
            "orderflow.outbox.publisher.enabled=false",
            // sin latencia: el test no gana nada esperando 80 ms por intento
            "payment.simulator.latency=0ms"
        })
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class CircuitBreakerIT extends AbstractIntegrationTest {

    private static final String CONSUMER = "payment.inventory-reserved";
    private static final String COLA = OrderflowTopology.QUEUE_PAYMENT_INVENTORY_RESERVED;
    private static final String DLQ = OrderflowTopology.deadLetterQueueOf(COLA);
    private static final Duration ESPERA = Duration.ofSeconds(20);

    /** sliding-window-size y minimum-number-of-calls de application.yml. */
    private static final int VENTANA = 20;

    /** Por encima de 5000 el simulador devuelve GATEWAY_TIMEOUT en todos los intentos. */
    private static final String IMPORTE_SIN_RESPUESTA = "9999.00";
    /** Termina en .13: CARD_DECLINED, un rechazo de un gateway que funciona. */
    private static final String IMPORTE_RECHAZADO = "31.13";
    /** Sin regla que lo case: el gateway lo autoriza. */
    private static final String IMPORTE_CORRECTO = "31.00";

    private static final String METRICA_ESTADO = "resilience4j.circuitbreaker.state";

    private final RabbitTemplate rabbit;
    private final JdbcTemplate jdbc;
    private final RetryProperties retry;
    private final MeterRegistry meters;
    private final CircuitBreaker circuito;
    private final RabbitAdmin admin;
    private final OutboxProbe outbox;
    private final AmqpProbe amqp;

    CircuitBreakerIT(
            RabbitTemplate rabbit,
            JdbcTemplate jdbc,
            RetryProperties retry,
            MeterRegistry meters,
            CircuitBreakerRegistry circuitos) {
        this.rabbit = rabbit;
        this.jdbc = jdbc;
        this.retry = retry;
        this.meters = meters;
        this.circuito = circuitos.find(CIRCUIT_BREAKER).orElseThrow();
        this.admin = new RabbitAdmin(rabbit.getConnectionFactory());
        this.outbox = new OutboxProbe(jdbc);
        this.amqp = new AmqpProbe(rabbit);
    }

    @BeforeEach
    void estadoLimpio() {
        admin.purgeQueue(COLA);
        admin.purgeQueue(DLQ);
        retry.tiers().forEach(ttl -> admin.purgeQueue(OrderflowTopology.retryQueueOf(COLA, ttl)));
        // refund antes que payment: lo referencia con una FK (V4, ADR-017)
        jdbc.update("DELETE FROM refund");
        jdbc.update("DELETE FROM payment");
        jdbc.update("DELETE FROM timed_out_order");
        jdbc.update("DELETE FROM outbox_event");
        jdbc.update("DELETE FROM processed_message");
        cerrarElCircuito();
    }

    /**
     * {@code transitionToClosedState()} y no {@code reset()}: en 2.3.0, {@code reset()} cambia el
     * estado sin pasar por la transición, así que no cancela el paso automático a HALF_OPEN que
     * programó la última apertura. Diez segundos después saltaría sobre el circuito que otro test
     * acaba de abrir a propósito. Las dos dejan métricas nuevas.
     */
    @AfterEach
    void cerrarElCircuito() {
        circuito.transitionToClosedState();
    }

    // ---------- tests ----------

    @Test
    void inventoryReserved_conElGatewaySinResponder_abreElCircuitoYLaMetricaDeEstadoLoMuestra() {
        assertThat(estado("closed")).isEqualTo(1.0);

        for (int i = 0; i < VENTANA; i++) {
            publicar(unaReserva(UUID.randomUUID(), IMPORTE_SIN_RESPUESTA));
        }

        Awaitility.await("el circuito se abre tras " + VENTANA + " timeouts")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(50))
                .untilAsserted(() -> assertThat(estado("open")).isEqualTo(1.0));
        assertThat(estado("closed")).isZero();
        assertThat(circuito.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        // Abierto, los reintentos ya no llegan al gateway: vuelven al instante, agotan los escalones
        // y los mensajes acaban en la DLQ. Se espera a todos para que ninguno siga rebotando cuando
        // el siguiente test reinicie el circuito.
        Awaitility.await("los " + VENTANA + " mensajes llegan a la DLQ")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> assertThat(enLaDlq()).isEqualTo(VENTANA));
        assertThat(circuito.getMetrics().getNumberOfNotPermittedCalls())
                .as("reintentos rechazados por el circuito abierto")
                .isPositive();
        assertThat(cobros()).isZero();
    }

    @Test
    void inventoryReserved_conElCircuitoAbierto_noLlamaAlGatewayYAgotaLosEscalonesHastaLaDlq() {
        circuito.transitionToOpenState();
        UUID orderId = UUID.randomUUID();
        // un importe que el gateway cobraría: si se llamara una sola vez, habría cobro
        EventEnvelope<InventoryReservedV1> reserva = unaReserva(orderId, IMPORTE_CORRECTO);

        publicar(reserva);

        Message muerto = amqp.awaitMessageContaining(DLQ, orderId.toString(), ESPERA);
        // transitorio y no permanente: recorrió los escalones en vez de ir a la DLQ al primer intento
        assertThat(muerto.getMessageProperties().getHeaders())
                .containsEntry("x-death-reason", "retries-exhausted")
                .containsEntry("x-retry-count", retry.tiers().size())
                .containsEntry("x-exception-class", GatewayUnavailableException.class.getName());
        assertThat(muerto.getMessageProperties()
                        .getHeaders()
                        .get("x-exception-message")
                        .toString())
                .contains(orderId.toString())
                .contains("circuito abierto");
        // los cinco intentos, el primero y los cuatro reintentos, los rechazó el circuito
        assertThat(circuito.getMetrics().getNumberOfNotPermittedCalls())
                .isEqualTo(1 + retry.tiers().size());

        // no se intentó cobrar: nada que publicar, y sin marca para que un replay lo vuelva a intentar
        assertThat(cobros()).isZero();
        assertThat(outbox.rowsOf(orderId.toString())).isEmpty();
        assertThat(marcado(reserva.id())).isFalse();
    }

    @Test
    void inventoryReserved_rechazadoConElCircuitoAbierto_seCobraUnaSolaVezCuandoSeCierra() {
        circuito.transitionToOpenState();
        UUID orderId = UUID.randomUUID();
        EventEnvelope<InventoryReservedV1> reserva = unaReserva(orderId, IMPORTE_CORRECTO);

        publicar(reserva);

        // Se cierra en cuanto rechaza el primer intento. Quedan cuatro reintentos en el próximo
        // segundo (los escalones del perfil it), y basta con que llegue a tiempo uno de ellos.
        Awaitility.await("el circuito rechaza el primer intento")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(10))
                .until(() -> circuito.getMetrics().getNumberOfNotPermittedCalls() >= 1);
        // el intento rechazado no deja rastro: ni cobro, ni marca que haría pasar el reintento por
        // duplicado
        assertThat(cobros()).isZero();
        assertThat(marcado(reserva.id())).isFalse();
        circuito.transitionToClosedState();

        Awaitility.await("el reintento cobra la orden " + orderId)
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> assertThat(cobros()).isEqualTo(1));
        assertThat(outbox.rowsOf(orderId.toString())).singleElement().satisfies(fila -> assertThat(fila)
                .containsEntry("event_type", PaymentSucceededV1.TYPE));
        assertThat(marcado(reserva.id())).isTrue();
        assertThat(enLaDlq()).isZero();
    }

    @Test
    void inventoryReserved_conTarjetasRechazadas_noAbreElCircuito() {
        for (int i = 0; i < VENTANA; i++) {
            publicar(unaReserva(UUID.randomUUID(), IMPORTE_RECHAZADO));
        }

        Awaitility.await("los " + VENTANA + " cobros rechazados")
                .atMost(ESPERA)
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> assertThat(cobros()).isEqualTo(VENTANA));

        // la ventana está llena y sin un solo fallo: un rechazo es la respuesta de un gateway sano
        assertThat(circuito.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(estado("closed")).isEqualTo(1.0);
        assertThat(circuito.getMetrics().getNumberOfSuccessfulCalls()).isEqualTo(VENTANA);
        assertThat(circuito.getMetrics().getNumberOfFailedCalls()).isZero();
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM payment WHERE failure_reason = 'CARD_DECLINED'", Integer.class))
                .isEqualTo(VENTANA);
    }

    // ---------- apoyo ----------

    /**
     * Valor de {@code resilience4j.circuitbreaker.state{name, state}}: 1 si el circuito está en ese
     * estado, 0 si no. Es la métrica que leerá el panel de Grafana (tarea 4.3).
     */
    private double estado(String estado) {
        Gauge gauge = meters.find(METRICA_ESTADO)
                .tag("name", CIRCUIT_BREAKER)
                .tag("state", estado)
                .gauge();
        assertThat(gauge)
                .as("%s{name=%s,state=%s} no está registrada", METRICA_ESTADO, CIRCUIT_BREAKER, estado)
                .isNotNull();
        return gauge.value();
    }

    private static EventEnvelope<InventoryReservedV1> unaReserva(UUID orderId, String importe) {
        InventoryReservedV1 data = new InventoryReservedV1(
                orderId,
                UUID.randomUUID(),
                List.of(new InventoryReservedV1.Line("SKU-1", 1)),
                new BigDecimal(importe),
                "EUR");
        return EventEnvelope.of("/orderflow/test", "order/" + orderId, data, null, null, "00-trazaprueba-01");
    }

    /** Publica al exchange de negocio igual que lo haría el publicador del outbox. */
    private void publicar(EventEnvelope<InventoryReservedV1> envelope) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setMessageId(envelope.id());
        props.setType(envelope.type());
        rabbit.send(
                OrderflowTopology.EXCHANGE_EVENTS,
                envelope.type(),
                new Message(EventJson.toJson(envelope).getBytes(StandardCharsets.UTF_8), props));
    }

    private int cobros() {
        Integer n = jdbc.queryForObject("SELECT count(*) FROM payment", Integer.class);
        return n != null ? n : 0;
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
