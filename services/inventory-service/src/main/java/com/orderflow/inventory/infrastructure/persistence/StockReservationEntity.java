package com.orderflow.inventory.infrastructure.persistence;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import com.orderflow.inventory.domain.ReservationStatus;

/**
 * Mapeo JPA de la reserva. Las líneas viven como {@code jsonb} y no como tabla hija: nadie
 * consulta por SKU reservado, solo se leen enteras para compensar, y una tabla más solo
 * añadiría un JOIN al camino caliente.
 */
@Entity
@Table(name = "stock_reservation")
public class StockReservationEntity {

    @Id
    private UUID id;

    @Column(name = "order_id", nullable = false, unique = true)
    private UUID orderId;

    // El enum del dominio es Java puro: la flecha prohibida es domain → infraestructura.
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ReservationStatus status;

    /** JSON ya serializado por el adaptador; Hibernate lo entrega tal cual a la columna jsonb. */
    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "lines", nullable = false, columnDefinition = "jsonb")
    private String lines;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "released_at")
    private Instant releasedAt;

    protected StockReservationEntity() {}

    public StockReservationEntity(
            UUID id, UUID orderId, ReservationStatus status, String lines, Instant createdAt, Instant releasedAt) {
        this.id = id;
        this.orderId = orderId;
        this.status = status;
        this.lines = lines;
        this.createdAt = createdAt;
        this.releasedAt = releasedAt;
    }

    public UUID getId() {
        return id;
    }

    public UUID getOrderId() {
        return orderId;
    }

    public ReservationStatus getStatus() {
        return status;
    }

    public void setStatus(ReservationStatus status) {
        this.status = status;
    }

    public String getLines() {
        return lines;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getReleasedAt() {
        return releasedAt;
    }

    public void setReleasedAt(Instant releasedAt) {
        this.releasedAt = releasedAt;
    }
}
