package com.orderflow.inventory.infrastructure.web;

import com.orderflow.inventory.domain.StockItem;

public record StockItemResponse(String sku, int available, int reserved) {

    public static StockItemResponse from(StockItem item) {
        return new StockItemResponse(item.sku(), item.available(), item.reserved());
    }
}
