package com.orderflow.payment.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.util.UUID;

import org.junit.jupiter.api.Test;

/** La devolución de un cobro, sin Spring ni base de datos (ADR-017). */
class RefundTest {

    private static final UUID ORDER_ID = UUID.randomUUID();

    @Test
    void of_conUnCobroAutorizado_devuelveElImporteEnteroYEnSuDivisa() {
        Payment cobro = Payment.succeeded(ORDER_ID, new BigDecimal("59.98"), "EUR", "AUTH-1");

        Refund devolucion = Refund.of(cobro, "RFND-1", "SAGA_TIMEOUT");

        assertThat(devolucion.paymentId()).isEqualTo(cobro.id());
        assertThat(devolucion.amount()).isEqualByComparingTo("59.98");
        assertThat(devolucion.currency()).isEqualTo("EUR");
        assertThat(devolucion.refundCode()).isEqualTo("RFND-1");
        assertThat(devolucion.reason()).isEqualTo("SAGA_TIMEOUT");
        // la devolución es otro hecho, con su propio id: no reutiliza el del cobro
        assertThat(devolucion.id()).isNotNull().isNotEqualTo(cobro.id());
        assertThat(devolucion.createdAt()).isNotNull();
    }

    @Test
    void of_conUnCobroFallido_seRechazaPorqueNoHayDineroQueDevolver() {
        Payment fallido = Payment.failed(ORDER_ID, new BigDecimal("10.13"), "EUR", FailureReason.CARD_DECLINED);

        // IllegalArgumentException a propósito: el clasificador la manda a la DLQ al primer intento
        // (ADR-010), porque reintentar no convierte un cobro fallido en uno autorizado
        assertThatThrownBy(() -> Refund.of(fallido, "RFND-1", "SAGA_TIMEOUT"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ORDER_ID.toString())
                .hasMessageContaining("FAILED");
    }

    @Test
    void of_sinCodigoDeDevolucion_seRechaza() {
        Payment cobro = Payment.succeeded(ORDER_ID, new BigDecimal("59.98"), "EUR", "AUTH-1");

        assertThatThrownBy(() -> Refund.of(cobro, " ", "SAGA_TIMEOUT")).isInstanceOf(IllegalArgumentException.class);
    }
}
