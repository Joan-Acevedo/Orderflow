package com.orderflow.inventory.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.InstanceOfAssertFactories.type;

import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;

/** RF-04: las reglas de reserva, en Java puro y sin contenedor (invariante 4). */
class WarehouseTest {

    private static final UUID ORDER = UUID.randomUUID();

    private static Warehouse almacenCon(StockItem... items) {
        return new Warehouse(List.of(items));
    }

    private static List<ReservationLine> pedido(String sku, int qty) {
        return List.of(new ReservationLine(sku, qty));
    }

    @Test
    void reserve_conStockSuficiente_apartaLasUnidadesYDevuelveLaReserva() {
        Warehouse almacen = almacenCon(StockItem.rehydrate("SKU-1", 10, 0));

        ReservationOutcome resultado = almacen.reserve(ORDER, pedido("SKU-1", 3));

        assertThat(resultado).isInstanceOfSatisfying(ReservationOutcome.Reserved.class, reservado -> {
            StockReservation reserva = reservado.reservation();
            assertThat(reserva.orderId()).isEqualTo(ORDER);
            assertThat(reserva.status()).isEqualTo(ReservationStatus.RESERVED);
            assertThat(reserva.lines()).containsExactly(new ReservationLine("SKU-1", 3));
        });
        // el stock no desaparece: se aparta, para que la compensación pueda devolverlo
        assertThat(almacen.items()).singleElement().satisfies(item -> {
            assertThat(item.available()).isEqualTo(7);
            assertThat(item.reserved()).isEqualTo(3);
        });
    }

    @Test
    void reserve_pidiendoExactamenteElDisponible_reserva() {
        Warehouse almacen = almacenCon(StockItem.rehydrate("SKU-1", 4, 0));

        ReservationOutcome resultado = almacen.reserve(ORDER, pedido("SKU-1", 4));

        assertThat(resultado).isInstanceOf(ReservationOutcome.Reserved.class);
        assertThat(almacen.items()).singleElement().satisfies(item -> assertThat(item.available())
                .isZero());
    }

    @Test
    void reserve_pidiendoMasDelDisponible_rechazaConOutOfStockYNoTocaElAlmacen() {
        Warehouse almacen = almacenCon(StockItem.rehydrate("SKU-1", 2, 0));

        ReservationOutcome resultado = almacen.reserve(ORDER, pedido("SKU-1", 5));

        assertThat(resultado)
                .asInstanceOf(type(ReservationOutcome.Rejected.class))
                .satisfies(rechazo -> {
                    assertThat(rechazo.reason()).isEqualTo(RejectionReason.OUT_OF_STOCK);
                    assertThat(rechazo.missing()).containsExactly(new MissingStock("SKU-1", 5, 2));
                });
        assertThat(almacen.items()).singleElement().satisfies(item -> {
            assertThat(item.available()).isEqualTo(2);
            assertThat(item.reserved()).isZero();
        });
    }

    @Test
    void reserve_conSkuFueraDelCatalogo_rechazaConUnknownSku() {
        Warehouse almacen = almacenCon(StockItem.rehydrate("SKU-1", 10, 0));

        ReservationOutcome resultado = almacen.reserve(ORDER, pedido("SKU-FANTASMA", 1));

        assertThat(resultado)
                .asInstanceOf(type(ReservationOutcome.Rejected.class))
                .satisfies(rechazo -> {
                    // un SKU inexistente no se arregla esperando; uno agotado, quizá sí
                    assertThat(rechazo.reason()).isEqualTo(RejectionReason.UNKNOWN_SKU);
                    assertThat(rechazo.missing()).containsExactly(new MissingStock("SKU-FANTASMA", 1, 0));
                });
    }

    @Test
    void reserve_conSkuDesconocidoYOtroAgotado_prefiereUnknownSku() {
        Warehouse almacen = almacenCon(StockItem.rehydrate("SKU-1", 1, 0));

        ReservationOutcome resultado = almacen.reserve(
                ORDER, List.of(new ReservationLine("SKU-1", 9), new ReservationLine("SKU-FANTASMA", 1)));

        assertThat(resultado)
                .asInstanceOf(type(ReservationOutcome.Rejected.class))
                .extracting(ReservationOutcome.Rejected::reason)
                .isEqualTo(RejectionReason.UNKNOWN_SKU);
    }

    @Test
    void reserve_conVariasLineasDelMismoSku_sumaLasCantidadesAntesDeComparar() {
        Warehouse almacen = almacenCon(StockItem.rehydrate("SKU-1", 5, 0));

        // 3 + 3 = 6 > 5: por separado cada línea cabría, y se reservaría de más
        ReservationOutcome resultado =
                almacen.reserve(ORDER, List.of(new ReservationLine("SKU-1", 3), new ReservationLine("SKU-1", 3)));

        assertThat(resultado)
                .asInstanceOf(type(ReservationOutcome.Rejected.class))
                .extracting(ReservationOutcome.Rejected::missing)
                .isEqualTo(List.of(new MissingStock("SKU-1", 6, 5)));
    }

    @Test
    void reserve_conVariasLineasDelMismoSkuQueCaben_dejaUnaSolaLineaAgregada() {
        Warehouse almacen = almacenCon(StockItem.rehydrate("SKU-1", 5, 0));

        ReservationOutcome resultado =
                almacen.reserve(ORDER, List.of(new ReservationLine("SKU-1", 2), new ReservationLine("SKU-1", 1)));

        assertThat(resultado)
                .asInstanceOf(type(ReservationOutcome.Reserved.class))
                .extracting(reservado -> reservado.reservation().lines())
                .isEqualTo(List.of(new ReservationLine("SKU-1", 3)));
    }

    @Test
    void reserve_conUnaLineaImposibleEntreVariasPosibles_noReservaNingunaDeLasOtras() {
        Warehouse almacen = almacenCon(StockItem.rehydrate("SKU-1", 10, 0), StockItem.rehydrate("SKU-2", 1, 0));

        ReservationOutcome resultado =
                almacen.reserve(ORDER, List.of(new ReservationLine("SKU-1", 2), new ReservationLine("SKU-2", 4)));

        assertThat(resultado).isInstanceOf(ReservationOutcome.Rejected.class);
        // reservar a medias dejaría un estado que la saga no sabe compensar
        assertThat(almacen.items())
                .allSatisfy(item -> assertThat(item.reserved()).isZero());
        assertThat(almacen.items()).extracting(StockItem::available).containsExactlyInAnyOrder(10, 1);
    }

    @Test
    void reserve_sinLineas_lanza() {
        Warehouse almacen = almacenCon(StockItem.rehydrate("SKU-1", 10, 0));

        assertThatIllegalArgumentException().isThrownBy(() -> almacen.reserve(ORDER, List.of()));
    }
}
