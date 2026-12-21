package com.orderflow.inventory.domain;

/**
 * Las existencias no cuadran con una reserva: falta un SKU que la reserva aparta, o hay menos
 * reservado del que dice. No es un desenlace de negocio, como sí lo es pedir más de lo disponible.
 * Es un almacén roto por un bug o por una corrección a mano.
 *
 * <p>Es una excepción propia, y no una {@link IllegalStateException} cualquiera, para que la
 * aplicación pueda reconocerla y tratarla como <b>permanente</b> (ADR-015). Las filas ya están
 * bloqueadas cuando se detecta, así que esperar no la arregla. Una excepción genérica se
 * reintentaría por los cuatro escalones antes de llegar a la DLQ.
 */
public class StockMismatchException extends IllegalStateException {

    public StockMismatchException(String message) {
        super(message);
    }
}
