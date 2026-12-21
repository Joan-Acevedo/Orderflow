package com.orderflow.order.application;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.orderflow.order.domain.OrderStatus;

/**
 * Un barrido del timeout de saga (RF-11, ADR-016): busca las órdenes paradas desde antes del corte
 * y vence cada una con {@link SagaTimeoutService}, en su propia transacción.
 *
 * <p>No es transaccional a propósito. Si el lote fuera una sola transacción, una orden que falla
 * revertiría las que ya vencieron, y los cerrojos de todas durarían lo que el lote entero.
 *
 * <p>Una orden que falla se registra y se salta. Sigue parada, así que el próximo barrido la
 * vuelve a encontrar. Si salen más órdenes que el límite, las demás esperan al barrido siguiente:
 * se toman primero las más antiguas.
 */
@Service
public class SagaTimeoutSweeper {

    private static final Logger log = LoggerFactory.getLogger(SagaTimeoutSweeper.class);

    private final OrderRepository orders;
    private final SagaTimeoutService timeouts;

    public SagaTimeoutSweeper(OrderRepository orders, SagaTimeoutService timeouts) {
        this.orders = orders;
        this.timeouts = timeouts;
    }

    /** @return cuántas órdenes vencieron en este barrido */
    public int sweep(Instant cutoff, int limit) {
        List<UUID> candidatas = orders.findStalled(OrderStatus.watchedBySagaTimeout(), cutoff, limit);
        int vencidas = 0;
        for (UUID orderId : candidatas) {
            try {
                if (timeouts.expire(orderId, cutoff)) {
                    vencidas++;
                }
            } catch (RuntimeException e) {
                log.error("No se pudo vencer la saga de la orden {}; se reintenta en el próximo barrido", orderId, e);
            }
        }
        if (vencidas > 0) {
            log.info("Timeout de saga: {} de {} órdenes candidatas vencidas", vencidas, candidatas.size());
        }
        return vencidas;
    }
}
