package com.orderflow.ejemplo.domain;

import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;

/** Fixture de {@code ReglasDeArquitecturaTest}: un dominio que solo usa el JDK y su propio paquete. */
public record Pedido(String id, List<Linea> lineas) {

    public Pedido {
        Objects.requireNonNull(id, "id");
        lineas = List.copyOf(lineas);
    }

    public BigDecimal total() {
        return lineas.stream().map(Linea::importe).reduce(BigDecimal.ZERO, BigDecimal::add);
    }

    public record Linea(String sku, BigDecimal importe) {}
}
