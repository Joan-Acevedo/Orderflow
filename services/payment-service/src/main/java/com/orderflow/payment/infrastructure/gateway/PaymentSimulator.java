package com.orderflow.payment.infrastructure.gateway;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

import com.orderflow.payment.infrastructure.gateway.PaymentSimulatorProperties.Outcome;
import com.orderflow.payment.infrastructure.gateway.PaymentSimulatorProperties.Rule;

/**
 * Decide el desenlace de un cobro a partir del importe. Sin Spring y sin efectos: se prueba con
 * un {@code new} y una tabla de importes.
 *
 * <p>{@code FLAKY_3_TIMES} es el único desenlace con memoria: falla tres veces por orden y a la
 * cuarta pasa. Esa cuenta vive **en memoria del proceso**, que es lo correcto para un simulador
 * —reiniciarlo reinicia el escenario— pero significa que con varias réplicas cada una lleva su
 * propia cuenta. Es un juguete de demo, no una pieza de producción.
 */
public final class PaymentSimulator {

    /** Falla este número de veces antes de dejar pasar el cobro. */
    static final int INTENTOS_FALLIDOS_DE_FLAKY = 3;

    private final PaymentSimulatorProperties properties;
    private final ConcurrentMap<UUID, AtomicInteger> intentosPorOrden = new ConcurrentHashMap<>();

    public PaymentSimulator(PaymentSimulatorProperties properties) {
        this.properties = properties;
    }

    public Outcome decide(UUID orderId, BigDecimal amount) {
        // Se normaliza a 2 decimales antes de comparar: "31.1" y "31.10" son el mismo dinero,
        // pero solo el segundo termina en ".10".
        BigDecimal importe = amount.setScale(2, RoundingMode.HALF_UP);

        Outcome elegido = properties.rules().stream()
                .filter(regla -> regla.matches(importe))
                .findFirst()
                .map(Rule::then)
                .orElse(properties.defaultOutcome());

        return elegido == Outcome.FLAKY_3_TIMES ? resolverFlaky(orderId) : elegido;
    }

    private Outcome resolverFlaky(UUID orderId) {
        int intento = intentosPorOrden
                .computeIfAbsent(orderId, id -> new AtomicInteger())
                .incrementAndGet();
        // se falla con un motivo transitorio: el escenario que demuestra es "reintentar acaba
        // funcionando", y un CARD_DECLINED no mejoraría por reintentarlo
        return intento <= INTENTOS_FALLIDOS_DE_FLAKY ? Outcome.GATEWAY_TIMEOUT : Outcome.SUCCESS;
    }

    /** Intentos registrados para una orden. Visible para los tests del escenario flaky. */
    int intentosDe(UUID orderId) {
        AtomicInteger contador = intentosPorOrden.get(orderId);
        return contador != null ? contador.get() : 0;
    }
}
