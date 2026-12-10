package com.cascada.sql.architecture;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

class SqlAdapterBoundaryTest {

    private static JavaClasses moduleClasses;

    @BeforeAll
    static void importClasses() {
        moduleClasses = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .withImportOption(location -> !location.asURI().toString().contains("/test-classes/"))
                .importPackages("com.cascada.sql");
    }

    @Test
    void calciteTypesStayOutOfConfiguration() {
        noClasses().that().resideInAPackage("com.cascada.sql.infra.configs..")
                .and().doNotHaveSimpleName("SqlQueryAdapters")
                .should().dependOnClassesThat().resideInAPackage("org.apache.calcite..")
                .because("table mappings are independent of the SQL parser")
                .check(moduleClasses);
    }

    @Test
    void configurationUsesOnlyItsOwnTypesAndTheJdk() {
        noClasses().that().resideInAPackage("com.cascada.sql.infra.configs..")
                .and().doNotHaveSimpleName("SqlQueryAdapters")
                .should().dependOnClassesThat().resideOutsideOfPackages(
                        "com.cascada.sql.infra.configs..", "java..")
                .check(moduleClasses);
    }

    @Test
    void doesNotReachIntoTheCachesServicesOrAdapters() {
        noClasses().that().resideInAPackage("com.cascada.sql..")
                .should().dependOnClassesThat().resideInAnyPackage(
                        "com.cascada.cache.domain.services..",
                        "com.cascada.cache.infra..")
                .because("this module implements the cache's ports; it must not know how the cache is built")
                .check(moduleClasses);
    }
}
