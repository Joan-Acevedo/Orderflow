package com.orderflow.order.domain;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Agregado raíz. Java puro: nada de Spring, JPA ni Jackson (invariante 4).
 * El total se calcula aquí, no se acepta del cliente.
 */
public class Order {

    private static final Pattern CURRENCY = Pattern.compile("^[A-Z]{3}$");

    private final UUID id;
    private final UUID customerId;
    private final List<OrderLine> lines;
    private final BigDecimal totalAmount;
    private final String currency;
    private final Instant createdAt;
    private OrderStatus status;
    private Instant statusChangedAt;
    private String correlationId;
    private long version;

    private Order(
            UUID id,
            UUID customerId,
            List<OrderLine> lines,
            BigDecimal totalAmount,
            String currency,
            OrderStatus status,
            String correlationId,
            long version,
            Instant createdAt,
            Instant statusChangedAt) {
        this.id = id;
        this.customerId = customerId;
        this.lines = lines;
        this.totalAmount = totalAmount;
        this.currency = currency;
        this.status = status;
        this.correlationId = correlationId;
        this.version = version;
        this.createdAt = createdAt;
        this.statusChangedAt = statusChangedAt;
    }

    /** Crea una orden nueva en PENDING. La correlación se asigna al envolver el primer evento. */
    public static Order create(UUID customerId, String currency, List<OrderLine> lines) {
        Objects.requireNonNull(customerId, "customerId");
        Objects.requireNonNull(currency, "currency");
        List<OrderLine> copy = List.copyOf(lines);
        if (copy.isEmpty()) {
            throw new IllegalArgumentException("Una orden tiene al menos una línea");
        }
        if (!CURRENCY.matcher(currency).matches()) {
            throw new IllegalArgumentException("currency debe ser ISO-4217 en mayúsculas: " + currency);
        }
        BigDecimal total = copy.stream().map(OrderLine::subtotal).reduce(BigDecimal.ZERO, BigDecimal::add);
        Instant now = Instant.now();
        return new Order(UUID.randomUUID(), customerId, copy, total, currency, OrderStatus.PENDING, null, 0, now, now);
    }

    /** Rehidrata desde la persistencia. No valida: la fila ya pasó por {@link #create}. */
    public static Order rehydrate(
            UUID id,
            UUID customerId,
            List<OrderLine> lines,
            BigDecimal totalAmount,
            String currency,
            OrderStatus status,
            String correlationId,
            long version,
            Instant createdAt,
            Instant statusChangedAt) {
        return new Order(
                id,
                customerId,
                List.copyOf(lines),
                totalAmount,
                currency,
                status,
                correlationId,
                version,
                createdAt,
                statusChangedAt);
    }

    /**
     * Aplica una transición validada por la máquina de estados (§4.4). La saga clasifica antes cada
     * evento con {@link SagaTransition#arrivalAt}, así que si aquí llega una ilegal es un bug.
     */
    public void transitionTo(OrderStatus target) {
        if (!status.canTransitionTo(target)) {
            throw new IllegalStateTransitionException(status, target);
        }
        this.status = target;
        this.statusChangedAt = Instant.now();
    }

    /** La correlación es el id del primer evento de la saga y se fija una sola vez. */
    public void assignCorrelation(String correlationId) {
        Objects.requireNonNull(correlationId, "correlationId");
        if (this.correlationId != null) {
            throw new IllegalStateException("La correlación ya fue asignada: " + this.correlationId);
        }
        this.correlationId = correlationId;
    }

    public UUID id() {
        return id;
    }

    public UUID customerId() {
        return customerId;
    }

    public List<OrderLine> lines() {
        return lines;
    }

    public BigDecimal totalAmount() {
        return totalAmount;
    }

    public String currency() {
        return currency;
    }

    public OrderStatus status() {
        return status;
    }

    public String correlationId() {
        return correlationId;
    }

    public long version() {
        return version;
    }

    public Instant createdAt() {
        return createdAt;
    }

    public Instant statusChangedAt() {
        return statusChangedAt;
    }
}
