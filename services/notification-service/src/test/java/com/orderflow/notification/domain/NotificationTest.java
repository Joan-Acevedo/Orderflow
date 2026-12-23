package com.orderflow.notification.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.orderflow.notification.domain.Notification.Line;

class NotificationTest {

    private static final UUID ORDER_ID = UUID.fromString("4f2a1c3e-8b7d-4e6f-9a0b-1c2d3e4f5a6b");

    @Test
    void received_conLineasYTotal_poneElIdEnElAsuntoYElTotalEnElCuerpo() {
        Notification aviso = Notification.received(
                ORDER_ID, List.of(new Line("SKU-1", 2, new BigDecimal("21.50"))), new BigDecimal("43.00"), "EUR");

        assertThat(aviso.orderId()).isEqualTo(ORDER_ID);
        assertThat(aviso.type()).isEqualTo(NotificationType.ORDER_RECEIVED);
        assertThat(aviso.subject()).isEqualTo("Order " + ORDER_ID + " received");
        assertThat(aviso.body()).contains("2 x SKU-1", "21.50 EUR", "Total: 43.00 EUR");
    }

    @Test
    void received_conImporteSinDecimales_muestraDosDecimales() {
        // El JSON puede traer 43 o 43.0: el email tiene que decir lo mismo que el POST
        Notification aviso = Notification.received(
                ORDER_ID, List.of(new Line("SKU-1", 1, new BigDecimal("43"))), new BigDecimal("43"), "EUR");

        assertThat(aviso.body()).contains("43.00 EUR", "Total: 43.00 EUR");
    }

    @Test
    void confirmed_conFecha_poneElIdYLaFechaIso() {
        Notification aviso = Notification.confirmed(ORDER_ID, Instant.parse("2026-12-22T10:15:30Z"));

        assertThat(aviso.type()).isEqualTo(NotificationType.ORDER_CONFIRMED);
        assertThat(aviso.subject()).isEqualTo("Order " + ORDER_ID + " confirmed");
        assertThat(aviso.body()).contains(ORDER_ID.toString(), "2026-12-22T10:15:30Z");
    }

    @Test
    void cancelled_conMotivo_loMuestraEnElCuerpo() {
        Notification aviso = Notification.cancelled(ORDER_ID, "CARD_DECLINED", Instant.parse("2026-12-22T10:15:30Z"));

        assertThat(aviso.type()).isEqualTo(NotificationType.ORDER_CANCELLED);
        assertThat(aviso.subject()).isEqualTo("Order " + ORDER_ID + " cancelled");
        assertThat(aviso.body()).contains("Reason: CARD_DECLINED", "2026-12-22T10:15:30Z");
    }

    @Test
    void constructor_sinOrderIdOTipo_lanzaNullPointerException() {
        assertThatThrownBy(() -> new Notification(null, NotificationType.ORDER_CONFIRMED, "s", "b"))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new Notification(ORDER_ID, null, "s", "b")).isInstanceOf(NullPointerException.class);
    }
}
