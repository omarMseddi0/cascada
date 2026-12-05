package com.cascada.spark.architecture;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

class SparkAdapterBoundaryTest {

    private static JavaClasses moduleClasses;

    @BeforeAll
    static void importClasses() {
        moduleClasses = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .withImportOption(location -> !location.asURI().toString().contains("/test-classes/"))
                .importPackages("com.cascada.spark");
    }

    @Test
    void sparkTypesStayOutOfConfiguration() {
        noClasses().that().resideInAPackage("com.cascada.spark.infra.configs..")
                .should().dependOnClassesThat().resideInAnyPackage("org.apache.spark..", "io.delta..")
                .because("the configuration contract must be testable without a Spark runtime")
                .check(moduleClasses);
    }

    @Test
    void onlyTheAdapterLayerReadsTheOperatingSystem() {
        noClasses().that().resideOutsideOfPackages("com.cascada.spark.infra.environment..")
                .should().callMethod(System.class, "getenv", String.class)
                .because("environment lookup is injected into the configuration builder")
                .check(moduleClasses);
    }

    @Test
    void configurationUsesOnlyItsModelsSharedSettingsAndTheJdk() {
        noClasses().that().resideInAPackage("com.cascada.spark.infra.configs..")
                .should().dependOnClassesThat().resideOutsideOfPackages(
                        "com.cascada.spark.infra.configs..", "com.cascada.sparkconfig.domain.models..", "java..")
                .check(moduleClasses);
    }

}
