package com.orderflow.e2e;

import static com.orderflow.e2e.SagaDriver.LIMITE_RECUPERACION;
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.orderflow.events.OrderCreatedV1;
import com.orderflow.testing.ContainerLifecycle;
import com.orderflow.testing.SharedContainers;

/**
 * Caos (docs/PLAN.md §7.3) · RNF-04 y RNF-01 — el broker se cae con sagas a medias y, al volver,
 * todas terminan solas, sin efectos perdidos ni dobles.
 *
 * <p>Las sagas que estaban en vuelo caen donde caen: puede que un consumidor hubiera comiteado y no
 * llegara a confirmar, o que el publicador enviara y no recibiera el confirm. En los dos casos el
 * mensaje vuelve a circular y la idempotencia lo absorbe. Ese reparto no es determinista. Por eso hay
 * una segunda tanda que sí lo es: órdenes creadas con el broker parado, cuyo evento solo puede salir
 * del outbox después. Sin ella, un broker que cayera cuando ya no quedaba nada en vuelo daría el test
 * por bueno sin haber probado nada.
 *
 * <p>Se llamaba {@code BrokerRestartChaosTest} en el plan; es un test de integración y sigue la
 * convención {@code *IT}.
 */
@Tag("chaos")
class BrokerRestartChaosIT {

    private static final int POR_TANDA = 5;
    private static final int CANTIDAD = 1;
    private static final int STOCK_INICIAL = 2 * POR_TANDA * CANTIDAD + 10;

    /** No acaba en .13, .77 ni .99 y no pasa de 5000: el simulador autoriza (§5.3). */
    private static final BigDecimal PRECIO = new BigDecimal("21.50");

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
        // si una aserción falla con el broker parado, el resto de la suite no puede heredarlo
        pila.restaurar();
    }

    @Test
    void elBrokerCaeConSagasEnVuelo_alVolverTodasLleganAConfirmedConUnSoloEfecto() {
        String sku = saga.sembrarStock(STOCK_INICIAL);
        Map<String, Integer> dlqAntes = saga.profundidadDeLasDlq();

        List<UUID> enVuelo = crearOrdenes(sku);
        ContainerLifecycle.stop(SharedContainers.RABBITMQ);
        List<UUID> conElBrokerCaido = crearOrdenes(sku);

        // RNF-01 de punta a punta: el cliente tiene su orden aunque no haya broker, y el evento queda
        // guardado esperando. Lo comprueba OutboxAtomicityIT en order-service; aquí, con la saga detrás
        for (UUID orderId : conElBrokerCaido) {
            assertThat(saga.outboxDeOrder(orderId))
                    .as("order.created.v1 de %s, guardado y sin publicar", orderId)
                    .singleElement()
                    .satisfies(fila -> {
                        assertThat(fila).containsEntry("event_type", OrderCreatedV1.TYPE);
                        assertThat(fila.get("published_at")).isNull();
                    });
        }

        ContainerLifecycle.start(SharedContainers.RABBITMQ);

        // Nadie reintenta a mano: el outbox drena con su backoff y los listeners se reconectan solos
        List<UUID> todas = new ArrayList<>(enVuelo);
        todas.addAll(conElBrokerCaido);
        todas.forEach(orderId -> saga.esperarEstado(orderId, "CONFIRMED", LIMITE_RECUPERACION));
        todas.forEach(invariantes::confirmadaConUnSoloEfecto);

        assertThat(saga.stockDe(sku))
                .as("el stock se descontó una vez por orden, ni más ni menos")
                .containsEntry("available", STOCK_INICIAL - todas.size() * CANTIDAD)
                .containsEntry("reserved", todas.size() * CANTIDAD);
        assertThat(saga.profundidadDeLasDlq())
                .as("un broker que se reinicia no es un fallo del mensaje: nada va a la DLQ")
                .isEqualTo(dlqAntes);
    }

    private static List<UUID> crearOrdenes(String sku) {
        List<UUID> creadas = new ArrayList<>();
        for (int i = 0; i < POR_TANDA; i++) {
            creadas.add(saga.crearOrden(sku, CANTIDAD, PRECIO));
        }
        return creadas;
    }
}
