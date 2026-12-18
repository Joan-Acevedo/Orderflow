package com.orderflow.messaging.dlq;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Lo que hizo un replay (ADR-013).
 *
 * @param target la cola de trabajo a la que se devolvieron
 * @param replayed los {@code message_id} republicados, en el orden en que salieron de la DLQ. Puede
 *     haber nulls: un mensaje sin {@code message_id} es justo de los que acaban en la DLQ (ADR-003)
 * @param interrupted si se paró antes de tiempo: el broker no aceptó una copia, o el canal falló a
 *     medias. Lo que no está en {@code replayed} sigue en la DLQ; si lo que falló fue un ack, ese
 *     mensaje está además en la cola de trabajo, y la idempotencia absorbe el doble.
 */
public record ReplayResult(String queue, String target, List<String> replayed, boolean interrupted) {

    public ReplayResult {
        replayed = Collections.unmodifiableList(new ArrayList<>(replayed));
    }
}
