package com.orderflow.order.infrastructure.web;

import java.io.UncheckedIOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.UUID;

import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderflow.order.application.CreateOrderService;
import com.orderflow.order.domain.Order;
import com.orderflow.order.infrastructure.persistence.IdempotencyKeyRepository;
import com.orderflow.order.infrastructure.persistence.IdempotencyKeyRepository.StoredResponse;

/**
 * RF-06: misma Idempotency-Key → misma respuesta grabada, nunca una segunda orden.
 *
 * <p>La creación de la orden y la grabación de la clave comitean en la MISMA transacción:
 * si la clave choca (carrera de dos peticiones simultáneas), el rollback deshace también la
 * orden perdedora y se re-emite la respuesta de quien ganó.
 */
@Component
public class IdempotentCreateOrderHandler {

    /** Lo que el controller re-emite: estado + cuerpo tal cual se grabó. */
    public record Result(int status, UUID orderId, String bodyJson) {}

    private final CreateOrderService createOrder;
    private final IdempotencyKeyRepository keys;
    private final TransactionTemplate tx;
    private final ObjectMapper mapper;

    public IdempotentCreateOrderHandler(
            CreateOrderService createOrder,
            IdempotencyKeyRepository keys,
            TransactionTemplate tx,
            ObjectMapper mapper) {
        this.createOrder = createOrder;
        this.keys = keys;
        this.tx = tx;
        this.mapper = mapper;
    }

    public Result handle(String key, CreateOrderRequest request) {
        String fingerprint = fingerprintOf(request);

        return keys.find(key)
                .map(stored -> replay(key, stored, fingerprint))
                .orElseGet(() -> createAndStore(key, fingerprint, request));
    }

    private Result createAndStore(String key, String fingerprint, CreateOrderRequest request) {
        try {
            return tx.execute(status -> {
                Order order = createOrder.create(request.toCommand());
                // se responde la forma normalizada por jsonb, que es la que verá todo replay
                String stored = keys.insert(key, fingerprint, order.id(), 201, toJson(OrderResponse.from(order)));
                return new Result(201, order.id(), stored);
            });
        } catch (DuplicateKeyException raceLost) {
            // DuplicateKeyException y no su padre DataIntegrityViolationException: solo el
            // choque de la PK de idempotency_key significa "otra petición ganó la carrera";
            // cualquier otra violación de integridad es un bug y debe propagarse intacta.
            // Nuestra orden ya fue revertida por el rollback; respondemos lo de la ganadora.
            StoredResponse stored =
                    keys.find(key).orElseThrow(() -> new IllegalStateException("Clave desaparecida: " + key, raceLost));
            return replay(key, stored, fingerprint);
        }
    }

    private static Result replay(String key, StoredResponse stored, String fingerprint) {
        if (!stored.fingerprint().equals(fingerprint)) {
            throw new IdempotencyKeyConflictException(key);
        }
        return new Result(stored.status(), stored.orderId(), stored.bodyJson());
    }

    private String fingerprintOf(CreateOrderRequest request) {
        try {
            byte[] canonical = mapper.writeValueAsBytes(request);
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(canonical);
            return HexFormat.of().formatHex(hash);
        } catch (JacksonException e) {
            throw new UncheckedIOException("Request no serializable para fingerprint", e);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 no disponible", e);
        }
    }

    private String toJson(OrderResponse response) {
        try {
            return mapper.writeValueAsString(response);
        } catch (JacksonException e) {
            throw new UncheckedIOException("Respuesta no serializable", e);
        }
    }
}
