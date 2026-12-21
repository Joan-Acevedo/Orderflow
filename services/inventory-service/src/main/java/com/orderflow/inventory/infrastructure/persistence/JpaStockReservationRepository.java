package com.orderflow.inventory.infrastructure.persistence;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.stereotype.Repository;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.orderflow.events.EventJson;
import com.orderflow.inventory.application.StockReservationRepository;
import com.orderflow.inventory.domain.ReservationLine;
import com.orderflow.inventory.domain.StockReservation;

/** Adaptador del puerto de reservas. Serializa las líneas a JSON para la columna jsonb. */
@Repository
public class JpaStockReservationRepository implements StockReservationRepository {

    private static final TypeReference<List<ReservationLine>> LINEAS = new TypeReference<>() {};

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

    @Override
    public Optional<StockReservation> lockByOrderId(UUID orderId) {
        return jpa.lockByOrderId(orderId).map(JpaStockReservationRepository::toDomain);
    }

    /**
     * Vuelca el estado sobre la entidad que {@link #lockByOrderId} ya dejó gestionada y bloqueada
     * en esta transacción: {@code getReferenceById} la devuelve del contexto de persistencia sin ir
     * a la base, y el UPDATE sale al comitear. Las líneas no se tocan: una reserva no cambia lo que
     * apartó, solo si lo sigue teniendo.
     */
    @Override
    public void updateStatus(StockReservation reservation) {
        StockReservationEntity entity = jpa.getReferenceById(reservation.id());
        entity.setStatus(reservation.status());
        entity.setReleasedAt(reservation.releasedAt());
    }

    private static StockReservation toDomain(StockReservationEntity entity) {
        return StockReservation.rehydrate(
                entity.getId(),
                entity.getOrderId(),
                fromJson(entity),
                entity.getStatus(),
                entity.getCreatedAt(),
                entity.getReleasedAt());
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

    /** El mismo formato que escribe {@link #toJson}: la lista de {@code ReservationLine} tal cual. */
    private static List<ReservationLine> fromJson(StockReservationEntity entity) {
        try {
            return EventJson.mapper().readValue(entity.getLines(), LINEAS);
        } catch (JacksonException e) {
            throw new IllegalStateException("Líneas de reserva ilegibles: " + entity.getOrderId(), e);
        }
    }
}
