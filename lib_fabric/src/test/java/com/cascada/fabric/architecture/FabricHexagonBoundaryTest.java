package com.cascada.fabric.architecture;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

/** Keeps cluster lifecycle and settings independent of the Kubernetes client. */
class FabricHexagonBoundaryTest {

    private static JavaClasses moduleClasses;

    @BeforeAll
    static void importClasses() {
        moduleClasses = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .withImportOption(location -> !location.asURI().toString().contains("/test-classes/"))
                .importPackages("com.cascada.fabric");
    }

    @Test
    void kubernetesTypesAppearOnlyInAdapters() {
        noClasses().that().resideInAPackage("com.cascada.fabric.domain..")
                .should().dependOnClassesThat().resideInAPackage("io.fabric8..")
                .because("the lifecycle rules must be provable without a Kubernetes client")
                .check(moduleClasses);
    }

    @Test
    void coreDependsOnlyOnItsOwnContractsModelsAndTheJdk() {
        noClasses().that().resideInAPackage("com.cascada.fabric.domain..")
                .should().dependOnClassesThat().resideOutsideOfPackages(
                        "com.cascada.fabric.domain..",
                        "com.cascada.sparkconfig.domain..", "java..")
                .check(moduleClasses);
    }

    @Test
    void domainDoesNotDependOnAdapters() {
        noClasses().that().resideInAPackage("com.cascada.fabric.domain..")
                .should().dependOnClassesThat().resideInAPackage("com.cascada.fabric.infra..")
                .because("dependencies point inwards only")
                .check(moduleClasses);
    }

    @Test
    void domainDoesNotPerformResourceOrFilesystemIo() {
        noClasses().that().resideInAPackage("com.cascada.fabric.domain..")
                .should().dependOnClassesThat().resideInAnyPackage("java.io..", "java.nio.file..")
                .because("resource loading belongs in an adapter")
                .check(moduleClasses);
    }

    /**
     * Only the environment adapter may read the process environment. This is the rule that makes "is this
     * code deterministic?" answerable by grep rather than by reading every file.
     */
    @Test
    void onlyTheAdapterLayerReadsTheOperatingSystem() {
        noClasses().that().resideOutsideOfPackages("com.cascada.fabric.infra..")
                .should().callMethod(System.class, "getenv", String.class)
                .because("reading the environment is I/O and belongs in an adapter")
                .check(moduleClasses);
    }
}
