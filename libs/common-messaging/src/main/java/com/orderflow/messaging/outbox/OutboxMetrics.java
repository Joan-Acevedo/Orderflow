package com.orderflow.messaging.outbox;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.jdbc.core.JdbcTemplate;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Lo que espera en el outbox, para Prometheus (docs/PLAN.md §8.2, ADR-021): cuántos eventos faltan
 * por publicar y cuánto lleva esperando el más viejo. Un lag que crece es un outbox atascado: el
 * broker no confirma, o el publicador no corre.
 *
 * <p>Se muestrea en un hilo propio cada {@code interval} y los gauges leen la última muestra. Si
 * consultaran la base en el scrape, una base que no responde colgaría el scrape entero hasta agotar
 * su timeout, y se perderían todas las métricas del servicio justo durante el incidente.
 *
 * <p>Si la consulta falla, los dos gauges valen {@code NaN} hasta la próxima muestra que funcione:
 * repetir el último valor diría que el outbox está como estaba, y nadie lo sabe. Por lo mismo, una
 * muestra con más de {@value #MUESTRAS_PERDIDAS_ANTES_DE_NAN} intervalos también vale {@code NaN}:
 * es lo que se ve mientras la consulta sigue colgada, esperando una conexión (30 s de Hikari) o un
 * lock, antes de fallar o sin llegar a fallar nunca.
 *
 * <p>{@code SmartLifecycle} y no {@code @Scheduled}, por lo mismo que {@link
 * OutboxPublisherScheduler}: la librería no obliga al servicio a activar la planificación.
 */
public final class OutboxMetrics implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OutboxMetrics.class);

    /** docs/PLAN.md §8.2. Gauge. En Prometheus, {@code orderflow_outbox_pending}. */
    public static final String METRIC_PENDING = "orderflow.outbox.pending";

    /** docs/PLAN.md §8.2. Gauge, en segundos. En Prometheus, {@code orderflow_outbox_lag_seconds}. */
    public static final String METRIC_LAG = "orderflow.outbox.lag.seconds";

    /** Lo mismo que el scrape de Prometheus del compose: muestrear más a menudo no se vería. */
    public static final Duration DEFAULT_SAMPLE_INTERVAL = Duration.ofSeconds(5);

    /**
     * {@code now()} y {@code created_at} salen del mismo reloj, el de Postgres: un desfase entre la
     * JVM y el contenedor no se cuela en el lag. Sin pendientes no hay mínimo, y el lag es 0.
     */
    private static final String SAMPLE = """
            SELECT count(*) AS pendientes,
                   COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0) AS lag
              FROM outbox_event
             WHERE published_at IS NULL
            """;

    /** Una muestra que falta es un retraso; tres seguidas, una consulta que no vuelve. */
    static final int MUESTRAS_PERDIDAS_ANTES_DE_NAN = 3;

    /** {@code tomadaEn}, en el reloj monotónico de la JVM: un cambio de hora no la caduca. */
    private record Sample(double pendientes, double lagSegundos, long tomadaEn) {}

    private static final Sample SIN_DATO = new Sample(Double.NaN, Double.NaN, 0);

    private final JdbcTemplate jdbc;
    private final Duration interval;
    private final LongSupplier relojNanos;
    private final long caducidadNanos;
    /** Una sola referencia: los dos gauges leen siempre la misma muestra, nunca una mezcla. */
    private volatile Sample ultima = SIN_DATO;

    private volatile boolean fallando;
    private ScheduledExecutorService executor;
    private volatile boolean running;

    public OutboxMetrics(JdbcTemplate jdbc, MeterRegistry meters, Duration interval) {
        this(jdbc, meters, interval, System::nanoTime);
    }

    /** Con el reloj a mano, para probar la caducidad sin esperarla. */
    OutboxMetrics(JdbcTemplate jdbc, MeterRegistry meters, Duration interval, LongSupplier relojNanos) {
        this.jdbc = Objects.requireNonNull(jdbc, "jdbc");
        this.interval = Objects.requireNonNull(interval, "interval");
        this.relojNanos = Objects.requireNonNull(relojNanos, "relojNanos");
        if (interval.toMillis() < 1) {
            throw new IllegalArgumentException("El intervalo de muestreo del outbox tiene que ser de al menos 1 ms");
        }
        this.caducidadNanos =
                interval.multipliedBy(MUESTRAS_PERDIDAS_ANTES_DE_NAN).toNanos();
        // strongReference: el gauge no puede quedarse sin objeto que leer aunque nadie más lo retenga
        Gauge.builder(METRIC_PENDING, this, m -> m.vigente().pendientes())
                .description("Eventos del outbox todavía sin publicar")
                .strongReference(true)
                .register(meters);
        Gauge.builder(METRIC_LAG, this, m -> m.vigente().lagSegundos())
                .description("Cuánto lleva esperando el evento más viejo sin publicar")
                .baseUnit("seconds")
                .strongReference(true)
                .register(meters);
    }

    /** Toma una muestra ahora. El hilo la repite cada intervalo; los tests la llaman a mano. */
    public void sample() {
        try {
            ultima = jdbc.queryForObject(
                    SAMPLE,
                    (rs, i) -> new Sample(rs.getLong("pendientes"), rs.getDouble("lag"), relojNanos.getAsLong()));
            if (fallando) {
                fallando = false;
                log.info("outbox: las métricas vuelven a tener dato");
            }
        } catch (RuntimeException e) {
            ultima = SIN_DATO;
            // Una vez por caída, no una cada cinco segundos: el publicador ya avisa de sus fallos
            if (!fallando) {
                fallando = true;
                log.warn("outbox: no se pudo medir lo pendiente; las métricas valen NaN hasta que se pueda", e);
            }
        }
    }

    /** La última muestra, o ninguna si es tan vieja que ya no dice cómo está el outbox. */
    private Sample vigente() {
        Sample muestra = ultima;
        if (muestra != SIN_DATO && relojNanos.getAsLong() - muestra.tomadaEn() > caducidadNanos) {
            return SIN_DATO;
        }
        return muestra;
    }

    @Override
    public void start() {
        executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "outbox-metrics");
            t.setDaemon(true);
            return t;
        });
        // sample() no lanza: una excepción aquí cancelaría las ejecuciones siguientes sin avisar
        executor.scheduleWithFixedDelay(this::sample, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
        running = true;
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
