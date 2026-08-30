package com.orderflow.inventory.infrastructure.persistence;

import java.util.Collection;
import java.util.List;

import jakarta.persistence.LockModeType;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface StockItemJpaRepository extends JpaRepository<StockItemEntity, String> {

    /**
     * {@code SELECT … ORDER BY sku FOR UPDATE}. El {@code ORDER BY} es la parte que evita los
     * deadlocks: con varios consumidores reservando conjuntos de SKU que se solapan, tomar
     * siempre los cerrojos en el mismo orden convierte un abrazo mortal en una espera.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select s from StockItemEntity s where s.sku in :skus order by s.sku")
    List<StockItemEntity> lockBySkus(@Param("skus") Collection<String> skus);
}
