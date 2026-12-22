package com.orderflow.order.infrastructure.messaging;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;

import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.orderflow.order.application.ApplySagaEventService;

class SagaEventListenerTest {

    @Test
    void constructor_alCrearse_registraSuConsumidorParaQueSusMetricasExistanACero() {
        ManualAckDispatcher dispatcher = mock(ManualAckDispatcher.class);

        new SagaEventListener(mock(ApplySagaEventService.class), mock(IdempotentHandler.class), dispatcher);

        // sin esto, el primer fallo después de arrancar no saldría en rate() (ADR-021)
        verify(dispatcher).registerConsumer(SagaEventListener.CONSUMER);
    }
}
