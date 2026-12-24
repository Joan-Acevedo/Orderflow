package com.orderflow.inventory.application;

import java.util.Collection;
import java.util.List;

import com.orderflow.inventory.domain.StockItem;

/** Puerto de persistencia de las existencias. Lo implementa la infraestructura JPA. */
public interface StockItemRepository {

    /**
     * Carga las existencias de esos SKU bloqueando las filas ({@code SELECT … FOR UPDATE}) y
     * <b>ordenadas por SKU</b>. El orden no es cosmético: dos transacciones que bloqueen los
     * mismos SKU en orden distinto se abrazan mutuamente (deadlock); tomándolos siempre en el
     * mismo orden, la segunda espera a la primera y sigue.
     *
     * <p>Los SKU inexistentes simplemente no vienen en la lista: distinguirlos es trabajo del
     * dominio.
     */
    List<StockItem> lockBySkus(Collection<String> skus);

    /** Todas las existencias, ordenadas por SKU y sin bloquear filas: solo para consultarlas. */
    List<StockItem> findAllOrderedBySku();

    void saveAll(Collection<StockItem> items);
}
