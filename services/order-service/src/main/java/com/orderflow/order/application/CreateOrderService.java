package com.orderflow.order.application;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.orderflow.events.EventEnvelope;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.messaging.outbox.OutboxAppender;
import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.OrderLine;

/**
 * Crea la orden y escribe order.created.v1 en el outbox EN LA MISMA transacción
 * (invariante 1): o comitean juntos o no existe ninguno. Publicar al broker es trabajo
 * del OutboxPublisher, nunca de este método. La orden cuenta en las métricas solo si comitea.
 */
@Service
public class CreateOrderService {

    static final String SOURCE = "/orderflow/order-service";

    private final OrderRepository orderRepository;
    private final OutboxAppender outbox;
    private final SagaMetrics metrics;

    public CreateOrderService(OrderRepository orderRepository, OutboxAppender outbox, SagaMetrics metrics) {
        this.orderRepository = orderRepository;
        this.outbox = outbox;
        this.metrics = metrics;
    }

    @Transactional
    public Order create(CreateOrderCommand command) {
        Order order = Order.create(
                command.customerId(),
                command.currency(),
                command.lines().stream()
                        .map(l -> new OrderLine(l.sku(), l.qty(), l.unitPrice()))
                        .toList());

        EventEnvelope<OrderCreatedV1> envelope = envelop(order);
        // la correlación de la saga ES el id del primer evento
        order.assignCorrelation(envelope.correlationId());

        Order saved = orderRepository.save(order);
        outbox.append(envelope, "order", order.id().toString());
        metrics.orderCreated(saved);
        return saved;
    }

    private static EventEnvelope<OrderCreatedV1> envelop(Order order) {
        OrderCreatedV1 data = new OrderCreatedV1(
                order.id(),
                order.customerId(),
                order.lines().stream()
                        .map(l -> new OrderCreatedV1.Line(l.sku(), l.qty(), l.unitPrice()))
                        .toList(),
                order.totalAmount(),
                order.currency());
        // correlationId null → este evento inicia la saga con su propio id. El contexto de traza no
        // va en el sobre: lo guarda el OutboxAppender desde el span del POST (ADR-020)
        return EventEnvelope.of(SOURCE, "order/" + order.id(), data, null, null, null);
    }
}
