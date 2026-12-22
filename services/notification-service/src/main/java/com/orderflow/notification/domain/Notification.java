package com.orderflow.notification.domain;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Un aviso al cliente sobre un hito de su orden (RF-13), ya redactado. Java puro (invariante 4): no
 * sabe de eventos ni de SMTP; los adaptadores traducen el evento a esto y esto a un email.
 *
 * <p>El texto va en inglés, como el README: es lo que se ve en la demo (ADR-022). El {@code orderId}
 * va en el asunto para que un buzón compartido se pueda buscar por orden.
 */
public record Notification(UUID orderId, NotificationType type, String subject, String body) {

    public Notification {
        Objects.requireNonNull(orderId, "orderId");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(subject, "subject");
        Objects.requireNonNull(body, "body");
    }

    /** Una línea de la orden tal como se enumera en el aviso de recepción. */
    public record Line(String sku, int qty, BigDecimal unitPrice) {
        public Line {
            Objects.requireNonNull(sku, "sku");
            Objects.requireNonNull(unitPrice, "unitPrice");
        }
    }

    public static Notification received(UUID orderId, List<Line> lines, BigDecimal totalAmount, String currency) {
        Objects.requireNonNull(totalAmount, "totalAmount");
        StringBuilder body = new StringBuilder("We have received your order ")
                .append(orderId)
                .append(".\n\n");
        for (Line line : lines) {
            body.append("  ")
                    .append(line.qty())
                    .append(" x ")
                    .append(line.sku())
                    .append(" @ ")
                    .append(money(line.unitPrice(), currency))
                    .append('\n');
        }
        body.append("Total: ")
                .append(money(totalAmount, currency))
                .append("\n\nWe will email you again when it is confirmed.");
        return new Notification(
                orderId, NotificationType.ORDER_RECEIVED, subject(orderId, "received"), body.toString());
    }

    public static Notification confirmed(UUID orderId, Instant confirmedAt) {
        return new Notification(
                orderId,
                NotificationType.ORDER_CONFIRMED,
                subject(orderId, "confirmed"),
                "Your order %s was confirmed on %s.".formatted(orderId, confirmedAt));
    }

    public static Notification cancelled(UUID orderId, String reason, Instant cancelledAt) {
        return new Notification(
                orderId,
                NotificationType.ORDER_CANCELLED,
                subject(orderId, "cancelled"),
                "Your order %s was cancelled on %s.\nReason: %s".formatted(orderId, cancelledAt, reason));
    }

    private static String subject(UUID orderId, String hito) {
        return "Order " + orderId + " " + hito;
    }

    /**
     * Siempre con dos decimales: el JSON puede traer {@code 43} o {@code 43.0} para el mismo importe
     * ({@code numeric(12,2)} en origen), y el aviso tiene que decir lo mismo que el POST.
     */
    private static String money(BigDecimal amount, String currency) {
        return amount.setScale(2, RoundingMode.HALF_EVEN).toPlainString() + " " + currency;
    }
}
