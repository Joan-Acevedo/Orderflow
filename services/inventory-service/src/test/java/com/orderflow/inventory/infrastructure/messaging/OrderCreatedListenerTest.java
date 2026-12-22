package com.orderflow.inventory.infrastructure.messaging;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;

import com.orderflow.inventory.application.ReleaseStockService;
import com.orderflow.inventory.application.ReserveStockService;
import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.listener.ManualAckDispatcher;

class OrderCreatedListenerTest {

    @Test
    void constructor_alCrearse_registraSuConsumidorParaQueSusMetricasExistanACero() {
        ManualAckDispatcher dispatcher = mock(ManualAckDispatcher.class);

        new OrderCreatedListener(
                mock(ReserveStockService.class),
                mock(ReleaseStockService.class),
                mock(IdempotentHandler.class),
                dispatcher);

        // sin esto, el primer fallo después de arrancar no saldría en rate() (ADR-021)
        verify(dispatcher).registerConsumer(OrderCreatedListener.CONSUMER);
    }
}
