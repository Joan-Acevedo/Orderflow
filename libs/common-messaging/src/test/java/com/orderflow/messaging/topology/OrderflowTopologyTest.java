package com.orderflow.messaging.topology;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class OrderflowTopologyTest {

    @ParameterizedTest
    @CsvSource({
        "PT5S,    q.order.saga.retry.5s",
        "PT30S,   q.order.saga.retry.30s",
        "PT2M,    q.order.saga.retry.2m",
        "PT10M,   q.order.saga.retry.10m",
        "PT0.1S,  q.order.saga.retry.100ms",
        // ni minutos ni segundos exactos: redondear daría el mismo nombre a dos TTL distintos
        "PT90S,   q.order.saga.retry.90s",
        "PT1.5S,  q.order.saga.retry.1500ms",
    })
    void retryQueueOf_nombraLaColaPorSuTtl(Duration ttl, String esperado) {
        assertThat(OrderflowTopology.retryQueueOf(OrderflowTopology.QUEUE_ORDER_SAGA, ttl))
                .isEqualTo(esperado);
    }
}
