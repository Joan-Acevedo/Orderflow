package com.orderflow.inventory.infrastructure.persistence;

import java.util.Collection;
import java.util.List;

import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Repository;

import com.orderflow.inventory.application.StockItemRepository;
import com.orderflow.inventory.domain.StockItem;

/** Adaptador del puerto de existencias: traduce dominio ↔ entidades JPA. */
@Repository
public class JpaStockItemRepository implements StockItemRepository {

    private final StockItemJpaRepository jpa;

    public JpaStockItemRepository(StockItemJpaRepository jpa) {
        this.jpa = jpa;
    }

    @Override
    public List<StockItem> lockBySkus(Collection<String> skus) {
        if (skus.isEmpty()) {
            return List.of();
        }
        return jpa.lockBySkus(skus).stream()
                .map(e -> StockItem.rehydrate(e.getSku(), e.getAvailable(), e.getReserved()))
                .toList();
    }

    @Override
    public List<StockItem> findAllOrderedBySku() {
        return jpa.findAll(Sort.by("sku")).stream()
                .map(e -> StockItem.rehydrate(e.getSku(), e.getAvailable(), e.getReserved()))
                .toList();
    }

    /**
     * Vuelca las cantidades sobre las entidades que {@link #lockBySkus} ya dejó gestionadas y
     * bloqueadas en esta transacción. Se recuperan con {@code getReferenceById}, que en este
     * punto devuelve la instancia del contexto de persistencia sin ir a la base; construir
     * entidades nuevas obligaría a un {@code merge} y perdería el número de versión.
     */
    @Override
    public void saveAll(Collection<StockItem> items) {
        for (StockItem item : items) {
            StockItemEntity entity = jpa.getReferenceById(item.sku());
            entity.setAvailable(item.available());
            entity.setReserved(item.reserved());
        }
    }
}
