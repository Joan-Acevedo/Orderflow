package com.orderflow.order.infrastructure.scheduling;

import java.time.Instant;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.orderflow.order.application.SagaTimeoutSweeper;

import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;

/**
 * Dispara el barrido del timeout de saga (RF-11, ADR-016). Cada réplica lo programa, pero ShedLock
 * deja pasar a una sola a la vez: la que gana el cerrojo de la tabla {@code shedlock} barre, y
 * las demás se saltan su turno sin esperar.
 *
 * <p>ShedLock solo evita trabajo repetido, no lo hace correcto. Si un barrido dura más que
 * {@code lockAtMostFor}, el cerrojo caduca y otra réplica empieza a la vez. Además, al acabar,
 * ShedLock suelta el cerrojo sin mirar quién lo tiene, así que puede quitárselo a la réplica que lo
 * tomó después. Ese solape es inocuo: {@code SagaTimeoutService} bloquea cada orden y vuelve a
 * comprobar que sigue parada.
 *
 * <ul>
 *   <li>{@code lockAtMostFor} (1 min por defecto): cuánto tardan las demás réplicas en tomar el
 *       relevo si la que barre muere con el cerrojo tomado. Un lote de 100 órdenes tarda menos de
 *       un segundo, así que sobra margen.
 *   <li>{@code lockAtLeastFor} (10 s por defecto): cuánto se mantiene el cerrojo aunque el
 *       barrido acabe antes. Así dos réplicas con los relojes algo desfasados no barren una
 *       detrás de otra.
 * </ul>
 *
 * <p>{@code orderflow.saga.timeout.enabled: false} lo apaga. Lo usa el perfil {@code it}: el job
 * depende del reloj y cambia órdenes de cualquier clase de test, y los contextos cacheados lo
 * dejarían corriendo durante toda la suite.
 */
@Component
@ConditionalOnProperty(prefix = "orderflow.saga.timeout", name = "enabled", matchIfMissing = true)
public class SagaTimeoutJob {

    /** Nombre del cerrojo en la tabla {@code shedlock}. Es una fila por job, no por réplica. */
    public static final String LOCK_NAME = "saga-timeout";

    private final SagaTimeoutSweeper sweeper;
    private final SagaTimeoutProperties properties;

    public SagaTimeoutJob(SagaTimeoutSweeper sweeper, SagaTimeoutProperties properties) {
        this.sweeper = sweeper;
        this.properties = properties;
    }

    @Scheduled(
            initialDelayString = "${orderflow.saga.timeout.poll-interval:30s}",
            fixedDelayString = "${orderflow.saga.timeout.poll-interval:30s}")
    @SchedulerLock(
            name = LOCK_NAME,
            lockAtMostFor = "${orderflow.saga.timeout.lock-at-most-for:PT1M}",
            lockAtLeastFor = "${orderflow.saga.timeout.lock-at-least-for:PT10S}")
    public void sweep() {
        // El corte sale del reloj de la JVM, el mismo con el que la orden escribe status_changed_at
        sweeper.sweep(Instant.now().minus(properties.after()), properties.batchSize());
    }
}
