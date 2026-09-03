package com.orderflow.messaging.listener;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration;
import org.springframework.boot.autoconfigure.amqp.RabbitProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import com.orderflow.messaging.ListenerAutoConfiguration;

/**
 * Invariante 3: un servicio conectado al broker no arranca si su política de consumo no es
 * ack manual y reject sin requeue.
 *
 * <p>No hace falta contenedor: {@code RabbitProperties} se puebla sin hablar con el broker, y
 * lo que se prueba es que el contexto se niega a levantarse.
 */
class ListenerInvariantsVerifierTest {

    private final ApplicationContextRunner contexto = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(RabbitAutoConfiguration.class, ListenerAutoConfiguration.class));

    private static RabbitProperties propiedades(AcknowledgeMode ack, Boolean requeue) {
        RabbitProperties properties = new RabbitProperties();
        properties.getListener().getSimple().setAcknowledgeMode(ack);
        properties.getListener().getSimple().setDefaultRequeueRejected(requeue);
        return properties;
    }

    @Test
    void verify_conAckManualYSinRequeue_pasa() {
        assertThatCode(() -> ListenerInvariantsVerifier.verify(propiedades(AcknowledgeMode.MANUAL, false)))
                .doesNotThrowAnyException();
    }

    @Test
    void verify_conUnAckQueNoEsManual_lanzaExplicandoElRiesgo() {
        // NONE ni siquiera confirma la entrega: es el más extremo de los modos que no son
        // MANUAL. El guardián no lleva una lista de modos prohibidos, exige MANUAL, así que
        // uno cualquiera prueba la regla. El peligroso en la práctica es el automático, que es
        // lo que Spring aplica cuando no se declara nada, y eso lo cubre el test siguiente.
        assertThatIllegalStateException()
                .isThrownBy(() -> ListenerInvariantsVerifier.verify(propiedades(AcknowledgeMode.NONE, false)))
                .withMessageContaining("acknowledge-mode")
                .withMessageContaining("pierde el mensaje");
    }

    @Test
    void verify_sinDeclararElAck_lanzaIgual() {
        // no declararlo deja el default de Spring AMQP, que es automático: un no-dicho es tan
        // peligroso como decirlo mal, y por eso también revienta
        assertThatIllegalStateException()
                .isThrownBy(() -> ListenerInvariantsVerifier.verify(propiedades(null, false)))
                .withMessageContaining("al no declararse");
    }

    @Test
    void verify_conRequeueDeLosRechazados_lanzaExplicandoElBucle() {
        assertThatIllegalStateException()
                .isThrownBy(() -> ListenerInvariantsVerifier.verify(propiedades(AcknowledgeMode.MANUAL, true)))
                .withMessageContaining("default-requeue-rejected")
                .withMessageContaining("bucle infinito");
    }

    @Test
    void verify_sinDeclararElRequeue_lanzaIgual() {
        // el default de Spring AMQP es devolverlo a la cola
        assertThatIllegalStateException()
                .isThrownBy(() -> ListenerInvariantsVerifier.verify(propiedades(AcknowledgeMode.MANUAL, null)))
                .withMessageContaining("default-requeue-rejected");
    }

    @Test
    void contexto_conLaPoliticaCorrecta_arrancaYExponeElDispatcher() {
        contexto.withPropertyValues(
                        "spring.rabbitmq.listener.simple.acknowledge-mode=manual",
                        "spring.rabbitmq.listener.simple.default-requeue-rejected=false")
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx).hasSingleBean(ManualAckDispatcher.class);
                    assertThat(ctx).hasSingleBean(ListenerInvariantsVerifier.class);
                });
    }

    @Test
    void contexto_sinPoliticaDeclarada_noArranca() {
        // el caso que de verdad importa: alguien añade un servicio nuevo y se olvida del YAML
        contexto.run(ctx -> assertThat(ctx)
                .getFailure()
                .rootCause()
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Invariante 3"));
    }
}
