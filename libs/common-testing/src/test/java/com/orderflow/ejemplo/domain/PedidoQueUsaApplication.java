package com.orderflow.ejemplo.domain;

import com.orderflow.ejemplo.application.ServicioDePedidos;

/**
 * Fixture de {@code ReglasDeArquitecturaTest}: un dominio que depende de application. No importa
 * ningún framework y aun así viola la regla. Una lista negra de frameworks no lo vería.
 */
public class PedidoQueUsaApplication {

    private final ServicioDePedidos servicio;

    public PedidoQueUsaApplication(ServicioDePedidos servicio) {
        this.servicio = servicio;
    }

    public ServicioDePedidos servicio() {
        return servicio;
    }
}
