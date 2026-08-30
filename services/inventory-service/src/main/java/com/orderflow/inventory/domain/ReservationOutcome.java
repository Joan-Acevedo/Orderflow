package com.orderflow.inventory.domain;

import java.util.List;

/**
 * Resultado de intentar reservar. Sellado: solo hay dos desenlaces y el compilador obliga a
 * tratarlos ambos, que es justo lo que evita que una reserva rechazada se quede sin evento y
 * deje la saga colgada esperando para siempre.
 */
public sealed interface ReservationOutcome {

    /** Se apartó todo lo pedido. */
    record Reserved(StockReservation reservation) implements ReservationOutcome {}

    /** No se apartó nada. {@code missing} detalla las líneas que lo impidieron. */
    record Rejected(RejectionReason reason, List<MissingStock> missing) implements ReservationOutcome {
        public Rejected {
            missing = List.copyOf(missing);
        }
    }
}
