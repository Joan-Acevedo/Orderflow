package com.orderflow.order.infrastructure.scheduling;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Umbral y tamaño de lote del timeout de saga (RF-11, ADR-016). La frecuencia del barrido y los
 * plazos del cerrojo se leen en las anotaciones de {@link SagaTimeoutJob}, con las claves que
 * documenta {@code application.yml}.
 *
 * @param after cuánto puede estar parada una orden en {@code PENDING} o {@code INVENTORY_RESERVED}
 *     antes de vencer. Por defecto 2 min (docs/PLAN.md §5.4). Es menor que la escalera de
 *     reintentos (12 min 35 s), y ADR-016 explica lo que eso cuesta
 * @param batchSize cuántas órdenes vence como mucho cada barrido. Las que sobren esperan al siguiente
 */
@ConfigurationProperties("orderflow.saga.timeout")
public record SagaTimeoutProperties(Duration after, Integer batchSize) {

    private static final Duration POR_DEFECTO = Duration.ofMinutes(2);
    private static final int LOTE_POR_DEFECTO = 100;

    public SagaTimeoutProperties {
        after = after != null ? after : POR_DEFECTO;
        batchSize = batchSize != null ? batchSize : LOTE_POR_DEFECTO;
        if (after.isNegative() || after.isZero()) {
            throw new IllegalArgumentException("orderflow.saga.timeout.after debe ser positivo: con " + after
                    + " vencería toda orden recién creada");
        }
        if (batchSize < 1) {
            throw new IllegalArgumentException(
                    "orderflow.saga.timeout.batch-size debe ser al menos 1: con " + batchSize + " no vencería nada");
        }
    }
}
