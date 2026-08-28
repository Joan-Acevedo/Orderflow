package com.orderflow.inventory.infrastructure.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

/** Mapeo JPA de las existencias. El dominio no conoce esta clase (invariante 4). */
@Entity
@Table(name = "stock_item")
public class StockItemEntity {

    @Id
    private String sku;

    @Column(nullable = false)
    private int available;

    @Column(nullable = false)
    private int reserved;

    /**
     * La reserva se hace bajo {@code SELECT … FOR UPDATE}, así que este contador no es lo que
     * protege del solapamiento. Se mantiene porque el bloqueo optimista sigue cubriendo
     * cualquier escritura futura que no pase por ese camino.
     */
    @Version
    @Column(nullable = false)
    private long version;

    protected StockItemEntity() {}

    public StockItemEntity(String sku, int available, int reserved) {
        this.sku = sku;
        this.available = available;
        this.reserved = reserved;
    }

    public String getSku() {
        return sku;
    }

    public int getAvailable() {
        return available;
    }

    public void setAvailable(int available) {
        this.available = available;
    }

    public int getReserved() {
        return reserved;
    }

    public void setReserved(int reserved) {
        this.reserved = reserved;
    }

    public long getVersion() {
        return version;
    }
}
