package com.orderflow.order.application;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.orderflow.events.Ulid;
import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.OrderLine;

/**
 * Crea la orden en PENDING. La escritura del evento order.created.v1 en el outbox llega en la
 * tarea 1.6 — nunca se publica directo al broker desde esta transacción (invariante 1).
 */
@Service
public class CreateOrderService {

    private final OrderRepository orderRepository;

    public CreateOrderService(OrderRepository orderRepository) {
        this.orderRepository = orderRepository;
    }

    @Transactional
    public Order create(CreateOrderCommand command) {
        Order order = Order.create(
                command.customerId(),
                command.currency(),
                command.lines().stream()
                        .map(l -> new OrderLine(l.sku(), l.qty(), l.unitPrice()))
                        .toList());
        // La correlación de la saga nace con la orden (tarea 1.6: pasará a ser el id
        // del primer evento, que es lo mismo generado en el mismo punto).
        order.assignCorrelation(Ulid.generate());
        return orderRepository.save(order);
    }
}
