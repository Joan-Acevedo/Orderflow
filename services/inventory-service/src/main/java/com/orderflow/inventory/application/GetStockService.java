package com.orderflow.inventory.application;

import java.util.List;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.orderflow.inventory.domain.StockItem;

/** Consulta de existencias (RF-14, ADR-027). No toma cerrojos: mirar el stock no frena una reserva. */
@Service
public class GetStockService {

    private final StockItemRepository stockItems;

    public GetStockService(StockItemRepository stockItems) {
        this.stockItems = stockItems;
    }

    @Transactional(readOnly = true)
    public List<StockItem> list() {
        return stockItems.findAllOrderedBySku();
    }
}
