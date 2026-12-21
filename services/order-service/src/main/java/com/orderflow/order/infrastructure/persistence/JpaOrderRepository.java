package com.orderflow.order.infrastructure.persistence;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import org.springframework.data.domain.Limit;
import org.springframework.stereotype.Repository;

import com.orderflow.order.application.OrderRepository;
import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.OrderLine;
import com.orderflow.order.domain.OrderStatus;

/** Adaptador del puerto de persistencia: traduce dominio ↔ entidades JPA. */
@Repository
public class JpaOrderRepository implements OrderRepository {

    private final OrderJpaRepository jpa;

    public JpaOrderRepository(OrderJpaRepository jpa) {
        this.jpa = jpa;
    }

    @Override
    public Order save(Order order) {
        return toDomain(jpa.save(toEntity(order)));
    }

    @Override
    public Optional<Order> findById(UUID id) {
        return jpa.findById(id).map(JpaOrderRepository::toDomain);
    }

    @Override
    public Optional<Order> lockById(UUID id) {
        return jpa.lockById(id).map(JpaOrderRepository::toDomain);
    }

    @Override
    public List<UUID> findStalled(Set<OrderStatus> statuses, Instant cutoff, int limit) {
        return jpa.findStalledIds(statuses, cutoff, Limit.of(limit));
    }

    /**
     * Vuelca el estado sobre la entidad que {@link #lockById} ya dejó gestionada y bloqueada en
     * esta transacción. Se recupera con {@code getReferenceById}, que aquí devuelve la instancia
     * del contexto de persistencia sin ir a la base; pasar por {@link #save} construiría una
     * entidad nueva y su {@code merge} borraría e insertaría de nuevo las líneas de la orden.
     */
    @Override
    public void updateStatus(Order order) {
        OrderEntity entity = jpa.getReferenceById(order.id());
        entity.setStatus(order.status());
        entity.setStatusChangedAt(order.statusChangedAt());
    }

    private static OrderEntity toEntity(Order order) {
        OrderEntity entity = new OrderEntity();
        entity.setId(order.id());
        entity.setCustomerId(order.customerId());
        entity.setStatus(order.status());
        entity.setTotalAmount(order.totalAmount());
        entity.setCurrency(order.currency());
        entity.setCorrelationId(order.correlationId());
        entity.setVersion(order.version());
        entity.setCreatedAt(order.createdAt());
        entity.setStatusChangedAt(order.statusChangedAt());
        entity.setLines(order.lines().stream()
                .map(l -> new OrderLineEntity(UUID.randomUUID(), l.sku(), l.qty(), l.unitPrice()))
                .toList());
        return entity;
    }

    private static Order toDomain(OrderEntity entity) {
        return Order.rehydrate(
                entity.getId(),
                entity.getCustomerId(),
                entity.getLines().stream()
                        .map(l -> new OrderLine(l.getSku(), l.getQty(), l.getUnitPrice()))
                        .toList(),
                entity.getTotalAmount(),
                entity.getCurrency(),
                entity.getStatus(),
                entity.getCorrelationId(),
                entity.getVersion(),
                entity.getCreatedAt(),
                entity.getStatusChangedAt());
    }
}
