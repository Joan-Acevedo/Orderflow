package com.orderflow.messaging.listener;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

import com.fasterxml.jackson.core.JacksonException;
import com.orderflow.messaging.listener.ProcessingOutcome.Permanent;
import com.orderflow.messaging.listener.ProcessingOutcome.Transient;

/**
 * Decide si un fallo mejora esperando (RF-07, invariante 8). El razonamiento, en ADR-010.
 *
 * <p>Solo se enumera lo <b>permanente</b>; el resto es transitorio, incluido lo que nadie ha
 * previsto. Los dos errores posibles no cuestan lo mismo: reintentar de más son unos minutos y
 * es seguro porque el consumidor es idempotente, mientras que descartar de más deja una orden
 * parada hasta que alguien mire la DLQ.
 *
 * <p>Se recorre la cadena de causas entera porque el motivo casi nunca es la excepción de fuera:
 * {@code EventJson} envuelve la de Jackson y Spring envuelve la que sale de un repositorio.
 */
public class ErrorClassifier {

    private static final List<Class<? extends Throwable>> PERMANENTES = List.of(
            // JSON malformado, o un evento que su propio record rechaza al construirse
            JacksonException.class,
            // una validación que este mismo mensaje no va a pasar nunca
            IllegalArgumentException.class,
            PermanentProcessingException.class);

    public ProcessingOutcome classify(RuntimeException error) {
        return esPermanente(error) ? new Permanent(error) : new Transient(error);
    }

    private static boolean esPermanente(Throwable error) {
        // Una cadena de causas puede tener ciclos; sin esto, clasificar colgaría al consumidor.
        Set<Throwable> vistas = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable causa = error; causa != null && vistas.add(causa); causa = causa.getCause()) {
            for (Class<? extends Throwable> tipo : PERMANENTES) {
                if (tipo.isInstance(causa)) {
                    return true;
                }
            }
        }
        return false;
    }
}
