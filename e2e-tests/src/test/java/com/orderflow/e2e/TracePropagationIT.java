package com.orderflow.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.trace.data.SpanData;

/**
 * Una orden confirmada es una sola traza, desde el POST hasta el último consumo (RNF-07, docs/PLAN.md
 * §8.1). Dos tramos:
 *
 * <ul>
 *   <li><b>El broker</b> (tarea 4.1, ADR-019): cada consumo es hijo del envío del mensaje que consume,
 *       aunque emisor y receptor sean servicios distintos.
 *   <li><b>El outbox</b> (tarea 4.2, ADR-020): cada envío cuelga de un span del outbox, y ese span de
 *       quien escribió la fila: el POST o el consumo que produjo el evento.
 * </ul>
 *
 * <p>Corre contra la configuración real de los cuatro servicios, así que falla si a uno le falta
 * {@code observation-enabled} en el template (el mensaje sale sin {@code traceparent} y el consumo
 * empieza una traza propia) o en el listener (no hay span de consumo). También falla si los spans
 * dejan de llevar la correlación con la que aquí se buscan. El muestreo no lo vigila: el harness lo
 * fija al 100 % para que el resultado no dependa de la variable de entorno.
 */
class TracePropagationIT {

    private static final AttributeKey<String> SERVICIO = AttributeKey.stringKey("service.name");
    /** Lo pone Spring AMQP en el span de envío */
    private static final AttributeKey<String> ROUTING_KEY =
            AttributeKey.stringKey("messaging.rabbitmq.destination.routing_key");
    /** Lo pone Spring AMQP en el span de consumo: la cola de la que se leyó */
    private static final AttributeKey<String> COLA = AttributeKey.stringKey("messaging.destination.name");

    /**
     * Los spans salen en lotes cada 5 s (el {@code BatchSpanProcessor} de OpenTelemetry). El último
     * consumo puede terminar justo después de que salga un lote.
     */
    private static final Duration LIMITE_EXPORTACION = Duration.ofSeconds(20);

    private static OrderflowStack pila;
    private static SagaDriver saga;

    @BeforeAll
    static void levantarElSistema() {
        pila = OrderflowStack.levantada();
        saga = new SagaDriver(pila);
    }

    @Test
    void unaOrdenConfirmada_cadaConsumoDeLaSaga_esHijoDelEnvioDeSuMensaje() {
        String sku = saga.sembrarStock(10);
        // 21.50 no casa con ninguna regla del simulador: el gateway autoriza (docs/PLAN.md §5.3)
        UUID orderId = saga.crearOrden(sku, 1, new BigDecimal("21.50"));
        saga.esperarEstado(orderId, "CONFIRMED");
        String correlacion = saga.correlacionDe(orderId);

        // Un conjunto y no una lista: si un evento llega adelantado y la saga lo reintenta (ADR-011),
        // cada intento es otro consumo colgado del mismo envío, y el salto es el mismo.
        await().atMost(LIMITE_EXPORTACION)
                .untilAsserted(() -> assertThat(saltos(pila.trazas().deLaCorrelacion(correlacion)))
                        .as("cada consumo, descrito por el envío del que cuelga")
                        .containsExactlyInAnyOrder(
                                "order-service[order.created.v1] -> inventory-service[q.inventory.order-created]",
                                "inventory-service[inventory.reserved.v1] -> payment-service[q.payment.inventory-reserved]",
                                "inventory-service[inventory.reserved.v1] -> order-service[q.order.saga]",
                                "payment-service[payment.succeeded.v1] -> order-service[q.order.saga]",
                                // el fan-out a notification-service (tarea 4.4) cuelga de los mismos envíos
                                "order-service[order.created.v1] -> notification-service[q.notification.order]",
                                "order-service[order.confirmed.v1] -> notification-service[q.notification.order]"));
    }

    @Test
    void unaOrdenConfirmada_laSagaEntera_esUnaSolaTrazaQueEmpiezaEnElPost() {
        String sku = saga.sembrarStock(10);
        UUID orderId = saga.crearOrden(sku, 1, new BigDecimal("21.50"));
        saga.esperarEstado(orderId, "CONFIRMED");
        String correlacion = saga.correlacionDe(orderId);

        await().atMost(LIMITE_EXPORTACION).untilAsserted(() -> {
            Set<String> trazas = pila.trazas().deLaCorrelacion(correlacion).stream()
                    .map(SpanData::getTraceId)
                    .collect(Collectors.toSet());
            // Sin la 4.2 salen cuatro, una por evento publicado. La del POST no lleva la correlación
            assertThat(trazas).as("las trazas en las que aparece la saga").hasSize(1);
            List<SpanData> traza = pila.trazas().deLaTraza(trazas.iterator().next());

            assertThat(traza)
                    .filteredOn(span -> !span.getParentSpanContext().isValid())
                    .extracting(TracePropagationIT::describir)
                    .as("la raíz de la traza")
                    .containsExactly("order-service[http post /api/v1/orders]");
            // Junto con el test de arriba (cada consumo cuelga de su envío) cierra la cadena entera
            assertThat(delOutbox(traza))
                    .as("cada span del outbox y cada envío, descritos por el span del que cuelgan")
                    .containsExactlyInAnyOrder(
                            "order-service[http post /api/v1/orders] -> order-service[outbox publish order.created.v1]",
                            "order-service[outbox publish order.created.v1] -> order-service[order.created.v1]",
                            "inventory-service[q.inventory.order-created]"
                                    + " -> inventory-service[outbox publish inventory.reserved.v1]",
                            "inventory-service[outbox publish inventory.reserved.v1]"
                                    + " -> inventory-service[inventory.reserved.v1]",
                            "payment-service[q.payment.inventory-reserved]"
                                    + " -> payment-service[outbox publish payment.succeeded.v1]",
                            "payment-service[outbox publish payment.succeeded.v1]"
                                    + " -> payment-service[payment.succeeded.v1]",
                            "order-service[q.order.saga] -> order-service[outbox publish order.confirmed.v1]",
                            "order-service[outbox publish order.confirmed.v1] -> order-service[order.confirmed.v1]");
        });
    }

    /**
     * Cada span de consumo como {@code emisor[routing key] -> receptor[cola]}. El emisor es el span
     * de envío que el consumo tiene como padre, en la misma traza. Si no lo hay, sale {@code sin
     * envío}, y la aserción lo enseña.
     */
    private static Set<String> saltos(List<SpanData> spans) {
        Map<String, SpanData> envios = spans.stream()
                .filter(span -> span.getKind() == SpanKind.PRODUCER)
                .collect(Collectors.toMap(TracePropagationIT::clave, Function.identity(), (a, b) -> a));
        return spans.stream()
                .filter(span -> span.getKind() == SpanKind.CONSUMER)
                .map(consumo -> {
                    SpanData envio = envios.get(consumo.getTraceId() + "/" + consumo.getParentSpanId());
                    return (envio == null ? "sin envío" : describir(envio)) + " -> " + describir(consumo);
                })
                .collect(Collectors.toSet());
    }

    /**
     * Los spans del outbox y los de envío, cada uno como {@code padre -> span}. Si el padre no está en
     * la traza, sale {@code sin padre}.
     */
    private static Set<String> delOutbox(List<SpanData> traza) {
        Map<String, SpanData> porId =
                traza.stream().collect(Collectors.toMap(TracePropagationIT::clave, Function.identity(), (a, b) -> a));
        return traza.stream()
                .filter(span -> span.getName().startsWith("outbox publish ") || span.getKind() == SpanKind.PRODUCER)
                .map(span -> {
                    SpanData padre = porId.get(span.getTraceId() + "/" + span.getParentSpanId());
                    return (padre == null ? "sin padre" : describir(padre)) + " -> " + describir(span);
                })
                .collect(Collectors.toSet());
    }

    /** {@code servicio[...]}: la routing key de un envío, la cola de un consumo, el nombre de lo demás. */
    private static String describir(SpanData span) {
        String detalle =
                switch (span.getKind()) {
                    case PRODUCER -> span.getAttributes().get(ROUTING_KEY);
                    case CONSUMER -> span.getAttributes().get(COLA);
                    default -> span.getName();
                };
        return span.getResource().getAttribute(SERVICIO) + "[" + detalle + "]";
    }

    private static String clave(SpanData span) {
        return span.getTraceId() + "/" + span.getSpanId();
    }
}
