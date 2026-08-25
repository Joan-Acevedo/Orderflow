package com.orderflow.messaging.outbox;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Ejecuta el publicador cada pollInterval (200 ms por defecto) en un hilo propio.
 * SmartLifecycle en vez de @Scheduled: la librería no obliga al servicio anfitrión a activar
 * @EnableScheduling ni comparte su pool con los jobs de negocio.
 */
public class OutboxPublisherScheduler implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisherScheduler.class);

    private final OutboxPublisher publisher;
    private final OutboxProperties properties;
    private ScheduledExecutorService executor;
    private volatile boolean running;

    public OutboxPublisherScheduler(OutboxPublisher publisher, OutboxProperties properties) {
        this.publisher = publisher;
        this.properties = properties;
    }

    @Override
    public void start() {
        executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "outbox-publisher");
            t.setDaemon(true);
            return t;
        });
        long intervalMs = properties.publisher().pollInterval().toMillis();
        executor.scheduleWithFixedDelay(this::drainSafely, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        running = true;
        log.info("outbox: publicador activo cada {} ms hacia '{}'", intervalMs, properties.exchange());
    }

    private void drainSafely() {
        try {
            publisher.publishPendingBatch();
        } catch (Exception e) {
            // nunca dejar morir el hilo del scheduler: el próximo tick reintenta
            log.error("outbox: fallo drenando el lote", e);
        }
    }

    @Override
    public void stop() {
        running = false;
        if (executor != null) {
            executor.shutdown();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
