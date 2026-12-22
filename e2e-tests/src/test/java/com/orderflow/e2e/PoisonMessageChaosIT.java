package com.orderflow.e2e;

import static com.orderflow.e2e.SagaDriver.CONSUMIDOR_DE_LA_SAGA;
import static com.orderflow.e2e.SagaDriver.CONSUMIDOR_DE_PAYMENT;
import static com.orderflow.e2e.SagaDriver.LIMITE_SAGA;
import static com.orderflow.e2e.SagaDriver.contador;
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

import com.orderflow.events.InventoryReservedV1;
import com.orderflow.messaging.dlq.DeadLetterPublisher;
import com.orderflow.messaging.dlq.DeadLetterReason;
import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.orderflow.messaging.retry.RetryScheduler;
import com.orderflow.messaging.topology.OrderflowTopology;
import com.orderflow.testing.AmqpProbe;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * Caos (docs/PLAN.md §7.3) — un JSON roto va a la DLQ al primer intento, sin recorrer los cuatro
 * escalones, y no atasca la cola de nadie.
 *
 * <p>Un JSON malformado no mejora esperando 10 minutos (invariante 8, ADR-010). Si se clasificara
 * como transitorio, ocuparía la escalera de retry durante 12 min 35 s antes de llegar a la DLQ. Se
 * publica con el tipo {@code inventory.reserved.v1}, que escuchan dos colas, y cada consumidor tiene
 * que llegar a la misma conclusión por su cuenta.
 */
@Tag("chaos")
class PoisonMessageChaosIT {

    private static final String DLQ_DE_PAYMENT =
            OrderflowTopology.deadLetterQueueOf(OrderflowTopology.QUEUE_PAYMENT_INVENTORY_RESERVED);
    private static final String DLQ_DE_LA_SAGA =
            OrderflowTopology.deadLetterQueueOf(OrderflowTopology.QUEUE_ORDER_SAGA);

    private static OrderflowStack pila;
    private static SagaDriver saga;
    private static Invariantes invariantes;

    @BeforeAll
    static void levantarElSistema() {
        pila = OrderflowStack.levantada();
        saga = new SagaDriver(pila);
        invariantes = new Invariantes(saga);
    }

    @AfterEach
    void restaurarLaPila() {
        pila.restaurar();
    }

    @Test
    void unJsonRoto_vaALaDlqDeCadaConsumidorAlPrimerIntentoYElFlujoSigue() {
        // los contadores de fallos y reintentos se exigen exactos: nada de otro test en mitad
        saga.esperarReposo();
        MeterRegistry metricasDePayment = pila.paymentMeters();
        MeterRegistry metricasDeOrder = pila.orderMeters();
        Contadores paymentAntes = Contadores.de(metricasDePayment, CONSUMIDOR_DE_PAYMENT);
        Contadores sagaAntes = Contadores.de(metricasDeOrder, CONSUMIDOR_DE_LA_SAGA);
        String messageId = UUID.randomUUID().toString();

        pila.rabbit().send(OrderflowTopology.EXCHANGE_EVENTS, InventoryReservedV1.TYPE, envenenado(messageId));

        AmqpProbe amqp = new AmqpProbe(pila.rabbit());
        for (String dlq : new String[] {DLQ_DE_PAYMENT, DLQ_DE_LA_SAGA}) {
            Message muerto = amqp.awaitDeadLetteredAtFirstAttempt(
                    dlq, messageId, DeadLetterReason.PERMANENT.headerValue(), LIMITE_SAGA);
            // El clasificador recorre la cadena de causas: el diagnóstico tiene que nombrar a Jackson,
            // no al envoltorio que la lanzó
            assertThat(muerto.getMessageProperties().<String>getHeader(DeadLetterPublisher.HEADER_EXCEPTION_CLASS))
                    .as("causa raíz del fallo en %s", dlq)
                    .startsWith("com.fasterxml.jackson");
        }

        // El contador de fallos sube antes de mover el mensaje: si la copia ya está en la DLQ, ya
        // cuenta. Un fallo permanente y ningún reintento, en cada consumidor
        assertThat(Contadores.de(metricasDePayment, CONSUMIDOR_DE_PAYMENT).menos(paymentAntes))
                .isEqualTo(new Contadores(1, 0, 0));
        assertThat(Contadores.de(metricasDeOrder, CONSUMIDOR_DE_LA_SAGA).menos(sagaAntes))
                .isEqualTo(new Contadores(1, 0, 0));

        // La cola no quedó atascada detrás del veneno: una orden normal pasa por los dos consumidores
        String sku = saga.sembrarStock(5);
        UUID orderId = saga.crearOrden(sku, 1, new BigDecimal("21.50"));
        saga.esperarEstado(orderId, "CONFIRMED");
        invariantes.confirmadaConUnSoloEfecto(orderId);
    }

    /** Un sobre cortado a la mitad, con tipo y {@code message_id} correctos: lo único roto es el JSON. */
    private static Message envenenado(String messageId) {
        MessageProperties propiedades = new MessageProperties();
        propiedades.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        propiedades.setMessageId(messageId);
        propiedades.setType(InventoryReservedV1.TYPE);
        String cortado = "{\"specversion\":\"1.0\",\"id\":\"" + messageId + "\",\"type\":\"" + InventoryReservedV1.TYPE
                + "\",\"data\":{\"orderId\":";
        return new Message(cortado.getBytes(StandardCharsets.UTF_8), propiedades);
    }

    /** Lo que el consumidor hizo con sus fallos: cuántos permanentes, transitorios y reintentos. */
    private record Contadores(double permanentes, double transitorios, double reintentos) {

        static Contadores de(MeterRegistry metricas, String consumidor) {
            return new Contadores(
                    contador(
                            metricas,
                            ManualAckDispatcher.METRIC_FAILURES,
                            "consumer",
                            consumidor,
                            "kind",
                            ManualAckDispatcher.KIND_PERMANENT),
                    contador(
                            metricas,
                            ManualAckDispatcher.METRIC_FAILURES,
                            "consumer",
                            consumidor,
                            "kind",
                            ManualAckDispatcher.KIND_TRANSIENT),
                    contador(metricas, RetryScheduler.METRIC_RETRY, "consumer", consumidor));
        }

        Contadores menos(Contadores antes) {
            return new Contadores(
                    permanentes - antes.permanentes, transitorios - antes.transitorios, reintentos - antes.reintentos);
        }
    }
}
