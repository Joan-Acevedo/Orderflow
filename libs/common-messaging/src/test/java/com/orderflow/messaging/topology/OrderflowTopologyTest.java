package com.orderflow.messaging.topology;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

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

    @Test
    void workQueueOf_conLaDlqDeUnaCola_devuelveEsaCola() {
        for (String cola : List.of(
                OrderflowTopology.QUEUE_INVENTORY_ORDER_CREATED,
                OrderflowTopology.QUEUE_PAYMENT_INVENTORY_RESERVED,
                OrderflowTopology.QUEUE_ORDER_SAGA,
                OrderflowTopology.QUEUE_NOTIFICATION_ORDER)) {
            assertThat(OrderflowTopology.workQueueOf(OrderflowTopology.deadLetterQueueOf(cola)))
                    .isEqualTo(cola);
        }
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"q.order.saga", ".dlq", "q.order.saga.dlq.x", "q.order.saga.retry.5s"})
    void workQueueOf_conAlgoQueNoEsUnaDlq_lanza(String noEsDlq) {
        // tratar una cola de trabajo como DLQ haría que el replay la vaciara en sí misma
        assertThatIllegalArgumentException().isThrownBy(() -> OrderflowTopology.workQueueOf(noEsDlq));
    }
}
