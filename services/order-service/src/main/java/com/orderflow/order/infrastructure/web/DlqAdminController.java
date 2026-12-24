package com.orderflow.order.infrastructure.web;

import java.util.List;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Pattern;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.orderflow.messaging.dlq.DeadLetterBrowser;
import com.orderflow.messaging.dlq.DeadLetterReplayer;
import com.orderflow.messaging.dlq.DeadLetterView;
import com.orderflow.messaging.dlq.ReplayResult;

/**
 * Administración de las DLQ de los cuatro servicios (RF-10, ADR-013). Vive aquí porque
 * order-service es el que tiene la API; el mecanismo está en common-messaging.
 *
 * <p>Sin autenticación, y order-service escucha en todas las interfaces: arrancado en una red
 * compartida, cualquiera en ella lee payloads y trazas de las cuatro DLQ y puede reprocesarlas. Es
 * aceptable mientras solo corra en una máquina de desarrollo; antes de desplegarlo en otro sitio,
 * esto no puede quedar abierto (ADR-013).
 */
@RestController
@RequestMapping("/api/v1/admin/dlq")
public class DlqAdminController {

    /**
     * Solo DLQ. Sobre una cola de trabajo, el peek devolvería a sus consumidores mensajes marcados
     * como reentregados, y el replay la vaciaría en sí misma.
     */
    private static final String DLQ = ".+\\.dlq";

    private final DeadLetterBrowser browser;
    private final DeadLetterReplayer replayer;

    public DlqAdminController(DeadLetterBrowser browser, DeadLetterReplayer replayer) {
        this.browser = browser;
        this.replayer = replayer;
    }

    /** Los primeros mensajes de la DLQ con su diagnóstico. No los consume. */
    @GetMapping("/{queue}")
    public List<DeadLetterView> peek(
            @PathVariable @Pattern(regexp = DLQ) String queue,
            @RequestParam(defaultValue = "10") @Min(1) @Max(DeadLetterBrowser.MAX_LIMIT) int limit) {
        return browser.peek(queue, limit);
    }

    /**
     * Devuelve los {@code count} primeros mensajes a su cola de trabajo. Si el replay se para a
     * medias, 503: el cuerpo dice cuáles sí se republicaron, y el resto sigue en la DLQ.
     */
    @PostMapping("/{queue}/replay")
    public ResponseEntity<?> replay(
            @PathVariable @Pattern(regexp = DLQ) String queue,
            @RequestParam(defaultValue = "1") @Min(1) @Max(DeadLetterReplayer.MAX_COUNT) int count) {
        ReplayResult resultado = replayer.replay(queue, count);
        if (!resultado.interrupted()) {
            return ResponseEntity.ok(resultado);
        }
        ProblemDetail problema = ProblemDetail.forStatusAndDetail(
                HttpStatus.SERVICE_UNAVAILABLE,
                ("El replay a %s se paró tras %d mensajes: el broker no aceptó una copia o el canal falló."
                                + " Lo que no está en 'replayed' sigue en %s")
                        .formatted(resultado.target(), resultado.replayed().size(), resultado.queue()));
        problema.setProperty("queue", resultado.queue());
        problema.setProperty("target", resultado.target());
        problema.setProperty("replayed", resultado.replayed());
        return ResponseEntity.of(problema).build();
    }
}
