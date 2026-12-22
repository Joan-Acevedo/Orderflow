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
 * La traza cruza el broker (tarea 4.1, RNF-07, ADR-019): cada consumo de la saga es hijo del envío
 * del mensaje que consume, aunque emisor y receptor sean servicios distintos.
 *
 * <p>Corre contra la configuración real de los tres servicios, así que falla si a uno le falta
 * {@code observation-enabled} en el template (el mensaje sale sin {@code traceparent} y el consumo
 * empieza una traza propia) o en el listener (no hay span de consumo). También falla si los spans
 * dejan de llevar la correlación con la que aquí se buscan. El muestreo no lo vigila: el harness lo
 * fija al 100 % para que el resultado no dependa de la variable de entorno.
 *
 * <p>Lo que todavía no prueba es que los saltos sean UNA traza. El outbox publica desde su propio
 * hilo, así que cada envío empieza una traza nueva. Unirlas es la tarea 4.2.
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
                                "payment-service[payment.succeeded.v1] -> order-service[q.order.saga]"));
    }

    /**
     * Cada span de consumo como {@code emisor[routing key] -> receptor[cola]}. El emisor es el span
     * de envío que el consumo tiene como padre, en la misma traza. Si no lo hay, sale {@code sin
     * envío}, y la aserción lo enseña.
     */
    private static Set<String> saltos(List<SpanData> spans) {
        Map<String, SpanData> envios = spans.stream()
                .filter(span -> span.getKind() == SpanKind.PRODUCER)
                .collect(Collectors.toMap(
                        span -> span.getTraceId() + "/" + span.getSpanId(), Function.identity(), (a, b) -> a));
        return spans.stream()
                .filter(span -> span.getKind() == SpanKind.CONSUMER)
                .map(consumo -> {
                    SpanData envio = envios.get(consumo.getTraceId() + "/" + consumo.getParentSpanId());
                    String emisor = envio == null
                            ? "sin envío"
                            : servicio(envio) + "[" + envio.getAttributes().get(ROUTING_KEY) + "]";
                    return emisor + " -> " + servicio(consumo) + "["
                            + consumo.getAttributes().get(COLA) + "]";
                })
                .collect(Collectors.toSet());
    }

    private static String servicio(SpanData span) {
        return span.getResource().getAttribute(SERVICIO);
    }
}
