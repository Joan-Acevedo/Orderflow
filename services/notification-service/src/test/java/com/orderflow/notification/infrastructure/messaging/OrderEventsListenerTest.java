package com.orderflow.notification.infrastructure.messaging;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;

import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.orderflow.notification.application.NotifyOrderService;

class OrderEventsListenerTest {

    @Test
    void constructor_alCrearse_registraSuConsumidorParaQueSusMetricasExistanACero() {
        ManualAckDispatcher dispatcher = mock(ManualAckDispatcher.class);

        new OrderEventsListener(mock(NotifyOrderService.class), mock(IdempotentHandler.class), dispatcher);

        // sin esto, el primer fallo después de arrancar no saldría en rate() (ADR-021)
        verify(dispatcher).registerConsumer(OrderEventsListener.CONSUMER);
    }
}
