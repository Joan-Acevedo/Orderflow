package com.orderflow.inventory.infrastructure.persistence;

import java.util.UUID;

import org.springframework.stereotype.Repository;

import com.fasterxml.jackson.core.JacksonException;
import com.orderflow.events.EventJson;
import com.orderflow.inventory.application.StockReservationRepository;
import com.orderflow.inventory.domain.StockReservation;

/** Adaptador del puerto de reservas. Serializa las líneas a JSON para la columna jsonb. */
@Repository
public class JpaStockReservationRepository implements StockReservationRepository {

    private final StockReservationJpaRepository jpa;

    public JpaStockReservationRepository(StockReservationJpaRepository jpa) {
        this.jpa = jpa;
    }

    @Override
    public boolean existsForOrder(UUID orderId) {
        return jpa.existsByOrderId(orderId);
    }

    @Override
    public void save(StockReservation reservation) {
        jpa.save(new StockReservationEntity(
                reservation.id(),
                reservation.orderId(),
                reservation.status(),
                toJson(reservation),
                reservation.createdAt(),
                reservation.releasedAt()));
    }

    /**
     * Se usa el mapper canónico de {@code common-events} en lugar de un {@code ObjectMapper}
     * inyectado: este servicio no expone HTTP, así que no hay autoconfiguración de Jackson que
     * proporcione uno, y no merece la pena declarar un bean para dos líneas de JSON.
     */
    private static String toJson(StockReservation reservation) {
        try {
            return EventJson.mapper().writeValueAsString(reservation.lines());
        } catch (JacksonException e) {
            throw new IllegalStateException("Líneas de reserva no serializables: " + reservation.orderId(), e);
        }
    }
}
