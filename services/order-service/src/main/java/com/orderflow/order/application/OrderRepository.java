package com.orderflow.order.application;

import java.util.Optional;
import java.util.UUID;

import com.orderflow.order.domain.Order;

/** Puerto de persistencia del agregado. Lo implementa la infraestructura JPA. */
public interface OrderRepository {

    Order save(Order order);

    Optional<Order> findById(UUID id);

    /**
     * Carga la orden bloqueando su fila ({@code SELECT … FOR UPDATE}). Lo usa el consumidor de
     * la saga: dos eventos de la misma orden pueden caer a la vez en consumidores distintos y,
     * sin cerrojo, los dos partirían del mismo estado y una de las dos transiciones se perdería.
     */
    Optional<Order> lockById(UUID id);

    /**
     * Persiste solo el cambio de estado. Existe aparte de {@link #save} porque save reconstruye
     * la orden entera —líneas incluidas— y en un cambio de estado eso borraría e insertaría de
     * nuevo las filas de {@code order_line} sin motivo.
     */
    void updateStatus(Order order);
}
