package com.orderflow.messaging.listener;

import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.boot.autoconfigure.amqp.RabbitProperties;

/**
 * Verifica el invariante 3 al arrancar y revienta el contexto si no se cumple.
 *
 * <p>Los dos defaults de Spring AMQP son justo los que este sistema no puede permitirse, y
 * ninguno de los dos avisa al elegirlos: se sufren en producción.
 *
 * <ul>
 *   <li>Un {@code acknowledge-mode} en modo automático confirma el mensaje al entregarlo. Un
 *       proceso que muere entre la entrega y el commit pierde el mensaje sin dejar rastro.
 *   <li>Un {@code default-requeue-rejected} activado devuelve a la cola lo que el consumidor
 *       rechaza. Con una excepción persistente es un bucle infinito a máxima velocidad.
 * </ul>
 *
 * <p>Por eso ambos se declaran explícitos en el {@code application.yml} de cada servicio y aquí
 * se comprueba que así sea: olvidarlos deja los defaults y el servicio no arranca, en vez de
 * arrancar y perder mensajes en silencio. Es el mismo fail-fast que exige publisher confirms
 * cuando el publicador del outbox está activo.
 *
 * <p>No se validan {@code prefetch} ni {@code concurrency}: son ajustes de rendimiento, no
 * invariantes. Un valor malo ahí hace el sistema lento; uno malo en los dos de arriba lo hace
 * incorrecto.
 */
public class ListenerInvariantsVerifier {

    public ListenerInvariantsVerifier(RabbitProperties properties) {
        verify(properties);
    }

    static void verify(RabbitProperties properties) {
        RabbitProperties.AmqpContainer container = contenedorConfigurado(properties);

        // null significa "no lo he dicho", y entonces manda el default de Spring AMQP,
        // que es AUTO. Un no-dicho es tan peligroso como decirlo mal.
        if (container.getAcknowledgeMode() != AcknowledgeMode.MANUAL) {
            throw new IllegalStateException(
                    "Invariante 3: spring.rabbitmq.listener.%s.acknowledge-mode debe ser MANUAL (es %s). "
                                    .formatted(tipo(properties), describir(container.getAcknowledgeMode()))
                            + "Con auto-ack, un proceso que muere entre la entrega y el commit pierde el mensaje.");
        }
        if (!Boolean.FALSE.equals(container.getDefaultRequeueRejected())) {
            throw new IllegalStateException(
                    "Invariante 3: spring.rabbitmq.listener.%s.default-requeue-rejected debe ser false (es %s). "
                                    .formatted(tipo(properties), describir(container.getDefaultRequeueRejected()))
                            + "Devolver a la cola lo que se rechaza es un bucle infinito con cualquier "
                            + "excepción persistente; el reject tiene que salir al DLX.");
        }
    }

    /** Spring configura un contenedor u otro según {@code spring.rabbitmq.listener.type}. */
    private static RabbitProperties.AmqpContainer contenedorConfigurado(RabbitProperties properties) {
        return switch (properties.getListener().getType()) {
            case SIMPLE -> properties.getListener().getSimple();
            case DIRECT -> properties.getListener().getDirect();
            case STREAM ->
                throw new IllegalStateException(
                        "OrderFlow no usa listeners de stream: la topología y el retry de docs/PLAN.md §2.5 "
                                + "asumen colas clásicas");
        };
    }

    private static String tipo(RabbitProperties properties) {
        return properties.getListener().getType().name().toLowerCase(java.util.Locale.ROOT);
    }

    private static String describir(Object valor) {
        return valor != null ? valor.toString() : "el default de Spring AMQP, al no declararse";
    }
}
