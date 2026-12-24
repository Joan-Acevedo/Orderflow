package com.orderflow.notification;

import com.orderflow.testing.arquitectura.ReglasDeArquitectura;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

/** Las reglas de arquitectura de ADR-026 sobre el código de producción de notification-service. */
@AnalyzeClasses(packages = "com.orderflow.notification", importOptions = ImportOption.DoNotIncludeTests.class)
class ArquitecturaTest {

    @ArchTest
    static final ArchRule dominio_dependeSoloDelJdkYDeSiMismo = ReglasDeArquitectura.DOMINIO_PURO;
}
