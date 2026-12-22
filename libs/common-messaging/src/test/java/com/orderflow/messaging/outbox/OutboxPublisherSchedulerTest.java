package com.orderflow.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

/**
 * El scheduler tiene que parar de verdad al detener el ciclo de vida del contexto.
 *
 * <p>No es un detalle: los tests que desactivan el publicador comparten base de datos con los que
 * lo activan, y un hilo que sobreviva a su contexto seguiría drenando el outbox de los demás. De
 * ahí el {@code @DirtiesContext} de {@code OutboxAtomicityIT}, que se apoya en que este
 * {@code stop()} funcione.
 */
class OutboxPublisherSchedulerTest {

    /** Publicador que no toca nada: solo cuenta cuántas veces lo llamó el scheduler. */
    private static final class PublicadorQueCuenta extends OutboxPublisher {
        private final AtomicInteger llamadas = new AtomicInteger();

        private PublicadorQueCuenta() {
            super(null, null, null, propiedades(), OutboxTracing.NOOP);
        }

        @Override
        public int publishPendingBatch() {
            llamadas.incrementAndGet();
            return 0;
        }
    }

    private static OutboxProperties propiedades() {
        return new OutboxProperties(
                new OutboxProperties.Publisher(true, Duration.ofMillis(20)),
                "orderflow.events",
                100,
                Duration.ofSeconds(5),
                Duration.ofMinutes(5));
    }

    @Test
    void start_arrancaElSondeoYStop_loDetieneDeVerdad() {
        PublicadorQueCuenta publicador = new PublicadorQueCuenta();
        OutboxPublisherScheduler scheduler = new OutboxPublisherScheduler(publicador, propiedades());

        scheduler.start();
        assertThat(scheduler.isRunning()).isTrue();
        Awaitility.await("el scheduler sondea")
                .atMost(Duration.ofSeconds(5))
                .until(() -> publicador.llamadas.get() > 0);

        scheduler.stop();
        assertThat(scheduler.isRunning()).isFalse();
        int trasParar = publicador.llamadas.get();

        // si el hilo siguiera vivo, con sondeo de 20 ms el contador crecería en medio segundo
        Awaitility.await("el contador deja de crecer")
                .during(Duration.ofMillis(500))
                .atMost(Duration.ofSeconds(2))
                .until(() -> publicador.llamadas.get() <= trasParar + 1);
    }

    @Test
    void unFalloDelPublicador_noMataElHiloDelScheduler() {
        AtomicInteger intentos = new AtomicInteger();
        OutboxPublisher explota = new OutboxPublisher(null, null, null, propiedades(), OutboxTracing.NOOP) {
            @Override
            public int publishPendingBatch() {
                intentos.incrementAndGet();
                throw new IllegalStateException("la base no responde");
            }
        };
        OutboxPublisherScheduler scheduler = new OutboxPublisherScheduler(explota, propiedades());

        scheduler.start();
        try {
            // scheduleWithFixedDelay CANCELA la tarea si escapa una excepción: por eso el
            // scheduler la captura. Sin eso, el outbox dejaría de drenarse para siempre tras
            // el primer fallo transitorio, en silencio.
            Awaitility.await("sigue reintentando tras el fallo")
                    .atMost(Duration.ofSeconds(5))
                    .until(() -> intentos.get() >= 3);
        } finally {
            scheduler.stop();
        }
    }
}
