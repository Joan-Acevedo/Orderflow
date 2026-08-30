package com.orderflow.inventory.domain;

import java.util.Objects;

/**
 * Existencias de un SKU. Java puro: nada de Spring, JPA ni Jackson (invariante 4).
 *
 * <p>No lleva {@code version}: el bloqueo optimista es una preocupación del mapeo JPA, y la
 * exclusión real la da el {@code SELECT … FOR UPDATE} con el que la aplicación carga estas
 * filas. Meter aquí el número de versión solo obligaría a arrastrarlo por el dominio.
 */
public final class StockItem {

    private final String sku;
    private int available;
    private int reserved;

    private StockItem(String sku, int available, int reserved) {
        this.sku = sku;
        this.available = available;
        this.reserved = reserved;
    }

    /** Rehidrata desde la persistencia. */
    public static StockItem rehydrate(String sku, int available, int reserved) {
        Objects.requireNonNull(sku, "sku");
        if (available < 0 || reserved < 0) {
            throw new IllegalArgumentException("Existencias negativas para " + sku);
        }
        return new StockItem(sku, available, reserved);
    }

    public boolean canReserve(int qty) {
        return qty > 0 && qty <= available;
    }

    /**
     * Mueve {@code qty} de disponible a reservado. El stock no desaparece: se aparta, para que
     * la compensación (3.6) pueda devolverlo sin necesitar el histórico.
     */
    public void reserve(int qty) {
        if (qty <= 0) {
            throw new IllegalArgumentException("qty debe ser positivo: " + qty);
        }
        if (!canReserve(qty)) {
            throw new InsufficientStockException(sku, qty, available);
        }
        available -= qty;
        reserved += qty;
    }

    public String sku() {
        return sku;
    }

    public int available() {
        return available;
    }

    public int reserved() {
        return reserved;
    }
}
