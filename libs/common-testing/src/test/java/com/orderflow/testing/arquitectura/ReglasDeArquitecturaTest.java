package com.orderflow.testing.arquitectura;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

import com.orderflow.ejemplo.domain.Pedido;
import com.orderflow.ejemplo.domain.PedidoConSpring;
import com.orderflow.ejemplo.domain.PedidoQueUsaApplication;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.lang.EvaluationResult;

/**
 * La regla de {@code domain/} no es un no-op: detecta lo que dice detectar (ADR-026). Los servicios
 * la ejecutan sobre su código, que hoy la cumple. Sin este test, un verde suyo no distinguiría
 * "el dominio es puro" de "la regla no mira nada".
 */
class ReglasDeArquitecturaTest {

    @Test
    void dominioPuro_conUnDominioQueSoloUsaElJdk_noTieneViolaciones() {
        EvaluationResult resultado = ReglasDeArquitectura.DOMINIO_PURO.evaluate(importar(Pedido.class));

        assertThat(resultado.hasViolation())
                .as("%s", resultado.getFailureReport())
                .isFalse();
    }

    @Test
    void dominioPuro_conUnDominioQueUsaSpring_informaDeLaViolacion() {
        EvaluationResult resultado = ReglasDeArquitectura.DOMINIO_PURO.evaluate(importar(PedidoConSpring.class));

        assertThat(resultado.hasViolation()).isTrue();
        assertThat(resultado.getFailureReport().getDetails())
                .anySatisfy(detalle -> assertThat(detalle).contains("org.springframework.stereotype.Component"));
    }

    @Test
    void dominioPuro_conUnDominioQueDependeDeApplication_informaDeLaViolacion() {
        // ningún framework a la vista: una lista negra no lo vería
        EvaluationResult resultado =
                ReglasDeArquitectura.DOMINIO_PURO.evaluate(importar(PedidoQueUsaApplication.class));

        assertThat(resultado.hasViolation()).isTrue();
        assertThat(resultado.getFailureReport().getDetails()).anySatisfy(detalle -> assertThat(detalle)
                .contains("com.orderflow.ejemplo.application.ServicioDePedidos"));
    }

    @Test
    void dominioPuro_sinNingunaClaseDeDominio_falla() {
        // un ArquitecturaTest con el paquete mal escrito tiene que dar rojo, no un verde vacío
        assertThatThrownBy(() -> ReglasDeArquitectura.DOMINIO_PURO.check(importar(ReglasDeArquitecturaTest.class)))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("failed to check any classes");
    }

    private static JavaClasses importar(Class<?>... clases) {
        return new ClassFileImporter().importClasses(clases);
    }
}
