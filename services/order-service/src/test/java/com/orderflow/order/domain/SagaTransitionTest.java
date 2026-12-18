package com.orderflow.order.domain;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import com.orderflow.order.domain.SagaTransition.Arrival;

class SagaTransitionTest {

    /** La matriz completa: cada evento contra cada estado en que puede encontrar a la orden. */
    @ParameterizedTest(name = "{0} con la orden en {1} → {2}")
    @CsvSource({
        "INVENTORY_RESERVED,           PENDING,            ON_TIME",
        "INVENTORY_RESERVED,           INVENTORY_RESERVED, LATE",
        "INVENTORY_RESERVED,           COMPENSATING,       LATE",
        "INVENTORY_RESERVED,           CONFIRMED,          LATE",
        "INVENTORY_RESERVED,           CANCELLED,          LATE",
        "INVENTORY_RESERVATION_FAILED, PENDING,            ON_TIME",
        "INVENTORY_RESERVATION_FAILED, INVENTORY_RESERVED, LATE",
        "INVENTORY_RESERVATION_FAILED, COMPENSATING,       LATE",
        "INVENTORY_RESERVATION_FAILED, CONFIRMED,          LATE",
        "INVENTORY_RESERVATION_FAILED, CANCELLED,          LATE",
        "PAYMENT_SUCCEEDED,            PENDING,            EARLY",
        "PAYMENT_SUCCEEDED,            INVENTORY_RESERVED, ON_TIME",
        "PAYMENT_SUCCEEDED,            COMPENSATING,       LATE",
        "PAYMENT_SUCCEEDED,            CONFIRMED,          LATE",
        "PAYMENT_SUCCEEDED,            CANCELLED,          LATE",
        "PAYMENT_FAILED,               PENDING,            EARLY",
        "PAYMENT_FAILED,               INVENTORY_RESERVED, ON_TIME",
        "PAYMENT_FAILED,               COMPENSATING,       LATE",
        "PAYMENT_FAILED,               CONFIRMED,          LATE",
        "PAYMENT_FAILED,               CANCELLED,          LATE",
        "INVENTORY_RELEASED,           PENDING,            EARLY",
        "INVENTORY_RELEASED,           INVENTORY_RESERVED, EARLY",
        "INVENTORY_RELEASED,           COMPENSATING,       ON_TIME",
        "INVENTORY_RELEASED,           CONFIRMED,          LATE",
        "INVENTORY_RELEASED,           CANCELLED,          LATE",
    })
    void arrivalAt_segunElEstadoDeLaOrden_clasificaElEvento(
            SagaTransition transicion, OrderStatus actual, Arrival esperado) {
        assertThat(transicion.arrivalAt(actual)).isEqualTo(esperado);
    }

    @ParameterizedTest
    @EnumSource(SagaTransition.class)
    void transicion_cualquiera_laAdmiteLaMaquinaDeEstados(SagaTransition transicion) {
        // si no, un evento a tiempo lanzaría IllegalStateTransitionException al aplicarse
        assertThat(transicion.from().canTransitionTo(transicion.to())).isTrue();
    }

    @Test
    void arrivalAt_liberacionConLaOrdenEnPending_noLaTrataComoAplicableAunqueVayaACancelled() {
        // PENDING → CANCELLED es una transición válida, pero la provoca la reserva fallida, no la
        // liberación de stock. Mirando solo el destino, esta liberación cancelaba la orden.
        assertThat(OrderStatus.PENDING.canTransitionTo(SagaTransition.INVENTORY_RELEASED.to()))
                .isTrue();

        assertThat(SagaTransition.INVENTORY_RELEASED.arrivalAt(OrderStatus.PENDING))
                .isEqualTo(Arrival.EARLY);
    }
}
