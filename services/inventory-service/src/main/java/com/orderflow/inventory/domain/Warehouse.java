package com.orderflow.inventory.domain;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Decide y aplica la reserva sobre las existencias que la transacción ya tiene bloqueadas.
 * Java puro: se prueba con un {@code new Warehouse(...)} y sin contenedor (invariante 4).
 *
 * <p>Recibe solo los SKU que la orden necesita, no el catálogo entero: quien lo construye es la
 * capa de aplicación después de un {@code SELECT … FOR UPDATE}, y un SKU ausente aquí significa
 * que no existe en el catálogo.
 */
public final class Warehouse {

    private final Map<String, StockItem> porSku = new LinkedHashMap<>();

    public Warehouse(Collection<StockItem> items) {
        for (StockItem item : items) {
            porSku.put(item.sku(), item);
        }
    }

    /**
     * Reserva todo o no reserva nada. La comprobación va completa ANTES de tocar una sola
     * unidad: aplicar sobre la marcha dejaría el almacén a medio reservar cuando falla la
     * última línea, y la reserva parcial no es un estado que la saga sepa compensar.
     */
    public ReservationOutcome reserve(UUID orderId, List<ReservationLine> requested) {
        List<ReservationLine> lineas = agregarPorSku(requested);

        List<MissingStock> desconocidos = new ArrayList<>();
        List<MissingStock> insuficientes = new ArrayList<>();
        for (ReservationLine linea : lineas) {
            StockItem item = porSku.get(linea.sku());
            if (item == null) {
                desconocidos.add(new MissingStock(linea.sku(), linea.qty(), 0));
            } else if (!item.canReserve(linea.qty())) {
                insuficientes.add(new MissingStock(linea.sku(), linea.qty(), item.available()));
            }
        }

        // Un SKU inexistente es un fallo distinto de uno agotado: el primero no se arregla
        // esperando y el segundo sí. Por eso son dos razones y no un genérico "no se pudo".
        if (!desconocidos.isEmpty()) {
            return new ReservationOutcome.Rejected(RejectionReason.UNKNOWN_SKU, desconocidos);
        }
        if (!insuficientes.isEmpty()) {
            return new ReservationOutcome.Rejected(RejectionReason.OUT_OF_STOCK, insuficientes);
        }

        for (ReservationLine linea : lineas) {
            porSku.get(linea.sku()).reserve(linea.qty());
        }
        return new ReservationOutcome.Reserved(StockReservation.create(orderId, lineas));
    }

    /**
     * Devuelve al disponible todo lo que apartó la reserva (compensación, RF-09) y devuelve la
     * reserva liberada para que la aplicación la persista.
     *
     * <p>Como {@link #reserve}, comprueba todas las líneas antes de tocar ninguna. Liberar a medias
     * dejaría la reserva en {@code RESERVED} con parte de su stock ya devuelto, y el siguiente
     * intento lo devolvería otra vez.
     *
     * <p>Un SKU ausente o con menos reservado del que dice la reserva no es un desenlace de
     * negocio, sino un almacén descuadrado: {@link StockMismatchException}, que la aplicación trata
     * como permanente (ADR-015).
     *
     * @throws StockMismatchException si el almacén no cuadra con la reserva
     * @throws IllegalStateException si la reserva ya estaba liberada; el no-op de una liberación
     *     repetida lo decide la aplicación antes de llegar aquí, así que esto sería un bug
     */
    public StockReservation release(StockReservation reservation) {
        if (reservation.isReleased()) {
            throw new IllegalStateException("La reserva %s ya estaba liberada".formatted(reservation.id()));
        }
        List<ReservationLine> lineas = agregarPorSku(reservation.lines());
        for (ReservationLine linea : lineas) {
            StockItem item = porSku.get(linea.sku());
            if (item == null) {
                throw new StockMismatchException("La reserva %s aparta %s, que no está en el almacén cargado"
                        .formatted(reservation.id(), linea.sku()));
            }
            if (!item.canRelease(linea.qty())) {
                throw new StockMismatchException("La reserva %s aparta %d de %s, pero solo hay %d reservadas"
                        .formatted(reservation.id(), linea.qty(), linea.sku(), item.reserved()));
            }
        }

        for (ReservationLine linea : lineas) {
            porSku.get(linea.sku()).release(linea.qty());
        }
        return reservation.release();
    }

    /** Las existencias tras la operación, para que la aplicación las persista. */
    public Collection<StockItem> items() {
        return porSku.values();
    }

    /**
     * Una orden puede traer dos líneas del mismo SKU (dos unidades pedidas por separado).
     * Sin sumarlas, cada una se compararía por su cuenta contra el disponible y dos líneas de
     * 3 pasarían habiendo solo 5 unidades.
     */
    private static List<ReservationLine> agregarPorSku(List<ReservationLine> requested) {
        if (requested.isEmpty()) {
            throw new IllegalArgumentException("No hay nada que reservar");
        }
        Map<String, Integer> sumas = new LinkedHashMap<>();
        for (ReservationLine linea : requested) {
            sumas.merge(linea.sku(), linea.qty(), Integer::sum);
        }
        return sumas.entrySet().stream()
                .map(e -> new ReservationLine(e.getKey(), e.getValue()))
                .toList();
    }
}
