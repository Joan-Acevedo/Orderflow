package com.orderflow.events;

import com.fasterxml.jackson.annotation.JsonIgnore;

/**
 * Payload de negocio (`data`) de un evento de OrderFlow. Sellada: el catálogo de eventos es
 * cerrado y conocido en compilación, lo que permite a {@code ContractComplianceTest} enumerar
 * los subtipos permitidos y garantizar que ningún evento se queda sin contrato.
 */
public sealed interface EventData
        permits OrderCreatedV1,
                OrderConfirmedV1,
                OrderCancelledV1,
                OrderTimedOutV1,
                InventoryReservedV1,
                InventoryReservationFailedV1,
                InventoryReleasedV1,
                PaymentSucceededV1,
                PaymentFailedV1,
                PaymentRefundedV1 {

    /** El {@code type} CloudEvents, formato {@code <agregado>.<hecho>.v<n>}. Es la routing key. */
    @JsonIgnore
    String eventType();
}
