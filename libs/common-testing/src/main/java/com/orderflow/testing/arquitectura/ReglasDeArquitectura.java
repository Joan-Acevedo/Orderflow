package com.orderflow.testing.arquitectura;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;

import com.tngtech.archunit.lang.ArchRule;

/**
 * Reglas de arquitectura que comparten los servicios (ADR-026). Cada servicio las ejecuta sobre sus
 * clases de producción en su {@code ArquitecturaTest}.
 */
public final class ReglasDeArquitectura {

    /**
     * Invariante 4: {@code domain/} es Java puro. Es una lista blanca, no negra. Además de Spring, JPA,
     * Jackson y AMQP, deja fuera el contrato de eventos (lleva anotaciones de Jackson), Micrometer y
     * cualquier dependencia hacia {@code application/} o {@code infrastructure/}.
     *
     * <p>Si un servicio la ejecuta sobre un paquete sin clases de dominio, falla: ArchUnit no da por
     * buena una regla que no comprobó nada.
     */
    public static final ArchRule DOMINIO_PURO = classes()
            .that()
            .resideInAPackage("com.orderflow..domain..")
            .should()
            .onlyDependOnClassesThat()
            .resideInAnyPackage("java..", "com.orderflow..domain..")
            .because("domain/ es Java puro (invariante 4 de CLAUDE.md, ADR-026)");

    private ReglasDeArquitectura() {}
}
