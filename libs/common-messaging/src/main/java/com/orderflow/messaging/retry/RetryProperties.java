package com.orderflow.messaging.retry;

import java.time.Duration;
import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Cuánto espera un mensaje antes de cada reintento, en orden. Cuántos hay es también cuántas veces
 * se reintenta.
 *
 * <p>Los comparten los cuatro servicios: cualquiera declara la topología entera, y si cada uno
 * tuviera sus tiempos habría colas de escalón que nadie usa.
 */
@ConfigurationProperties("orderflow.retry")
public record RetryProperties(List<Duration> tiers) {

    private static final List<Duration> POR_DEFECTO =
            List.of(Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(2), Duration.ofMinutes(10));

    public RetryProperties {
        tiers = tiers != null ? List.copyOf(tiers) : POR_DEFECTO;
        if (tiers.isEmpty()) {
            throw new IllegalArgumentException(
                    "orderflow.retry.tiers está vacío: todo fallo transitorio iría a la DLQ sin reintentarse");
        }
        for (Duration ttl : tiers) {
            if (ttl.toMillis() < 1) {
                throw new IllegalArgumentException(
                        "orderflow.retry.tiers contiene %s; el mínimo es 1 ms, con menos no habría espera"
                                .formatted(ttl));
            }
        }
    }
}
