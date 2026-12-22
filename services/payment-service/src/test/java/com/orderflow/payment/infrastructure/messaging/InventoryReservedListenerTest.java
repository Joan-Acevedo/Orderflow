package com.orderflow.payment.infrastructure.messaging;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;

import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.orderflow.payment.application.ChargePaymentService;
import com.orderflow.payment.application.RefundOnTimeoutService;

class InventoryReservedListenerTest {

    @Test
    void constructor_alCrearse_registraSuConsumidorParaQueSusMetricasExistanACero() {
        ManualAckDispatcher dispatcher = mock(ManualAckDispatcher.class);

        new InventoryReservedListener(
                mock(ChargePaymentService.class),
                mock(RefundOnTimeoutService.class),
                mock(IdempotentHandler.class),
                dispatcher);

        // sin esto, el primer fallo después de arrancar no saldría en rate() (ADR-021)
        verify(dispatcher).registerConsumer(InventoryReservedListener.CONSUMER);
    }
}
