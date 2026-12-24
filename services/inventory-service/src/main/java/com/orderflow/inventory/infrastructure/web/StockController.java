package com.orderflow.inventory.infrastructure.web;

import java.util.List;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.orderflow.inventory.application.GetStockService;

/**
 * Stock de solo lectura para el front de prueba (RF-14, ADR-027). Las existencias solo las cambian
 * los eventos de la saga: aquí no hay ni habrá escritura.
 */
@RestController
@RequestMapping("/api/v1/stock")
public class StockController {

    private final GetStockService getStock;

    public StockController(GetStockService getStock) {
        this.getStock = getStock;
    }

    @GetMapping
    public List<StockItemResponse> list() {
        return getStock.list().stream().map(StockItemResponse::from).toList();
    }
}
