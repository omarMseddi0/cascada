package com.cascada.app.architecture;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.Test;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

/** Concrete module implementations may be connected only by the composition root. */
class AppArchitectureTest {
    private static final JavaClasses CLASSES = new ClassFileImporter()
            .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .withImportOption(location -> !location.asURI().toString().contains("/test-classes/"))
            .importPackages("com.cascada.app");

    @Test
    void productionRecordsLiveInModelPackagesAcrossLibraries() {
        var platform = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .withImportOption(location -> !location.asURI().toString().contains("/test-classes/"))
                .importPackages("com.cascada");
        for (var type : platform) {
            if (type.isRecord()) {
                org.junit.jupiter.api.Assertions.assertTrue(
                        java.util.Arrays.asList(type.getPackageName().split("\\.")).contains("models"),
                        () -> type.getName() + " must belong to its owning layer's models package");
            }
        }
    }

    @Test
    void inboundAdaptersDependOnContractsAndModels() {
        noClasses().that().resideInAPackage("com.cascada.app.app..")
                .should().dependOnClassesThat().resideOutsideOfPackages(
                        "java..", "com.sun.net.httpserver..", "io.grpc..", "com.google.protobuf..",
                        "com.fasterxml.jackson..", "org.apache.parquet..", "org.apache.hadoop..",
                        "javax.annotation..", "lombok..", "com.google.common.util.concurrent..",
                        "com.cascada.app.app..", "com.cascada.app.adapter.in.grpc.protocol..",
                        "com.cascada.cache.domain.ports.in..", "com.cascada.cache.domain.models..",
                        "com.cascada.cache.domain.exceptions..",
                        "com.cascada.fabric.domain.ports.in..", "com.cascada.fabric.domain.models..",
                        "com.cascada.fabric.domain.exceptions..")
                .check(CLASSES);
    }

    @Test
    void httpAndGrpcAdaptersStayIndependent() {
        noClasses().that().resideInAPackage("com.cascada.app.app.http..")
                .should().dependOnClassesThat().resideInAnyPackage(
                        "com.cascada.app.app.grpc..", "com.cascada.app.adapter.in.grpc.protocol..", "io.grpc..")
                .check(CLASSES);
        noClasses().that().resideInAPackage("com.cascada.app.app.grpc..")
                .should().dependOnClassesThat().resideInAnyPackage(
                        "com.cascada.app.app.http..", "com.sun.net.httpserver..")
                .check(CLASSES);
    }

    @Test
    void outboundAdaptersDoNotDependOnCompositionOrServices() {
        noClasses().that().resideInAPackage("com.cascada.app.infra.execution..")
                .should().dependOnClassesThat().resideInAnyPackage(
                        "com.cascada.app.bootstrap..", "com.cascada.cache.domain.services..",
                        "com.cascada.fabric.infra..", "com.cascada.fabric.domain.services..",
                        "com.cascada.spark.infra..")
                .check(CLASSES);
    }

    @Test
    void onlyCompositionRootWiresConcreteLibraryImplementations() {
        noClasses().that().resideOutsideOfPackages("com.cascada.app.infra.configs..", "com.cascada.app.bootstrap..")
                .should().dependOnClassesThat().resideInAnyPackage(
                        "com.cascada.cache.infra..", "com.cascada.cache.domain.services..",
                        "com.cascada.fabric.infra..", "com.cascada.fabric.domain.services..",
                        "com.cascada.spark.infra..",
                        "com.cascada.sparkconfig.domain.services..", "com.cascada.sparkconfig.infra..",
                        "com.cascada.sql.infra..")
                .check(CLASSES);
    }

    @Test
    void settingsDoNotDependOnInfrastructure() {
        noClasses().that().resideInAPackage("com.cascada.app.infra.configs.models..")
                .and().haveSimpleNameEndingWith("Settings")
                .should().dependOnClassesThat().resideOutsideOfPackages(
                        "java..", "com.cascada.app.infra.configs.models..",
                        "com.cascada.app.app.models", "com.cascada.app.app.schedulers.models",
                        "com.cascada.cache.domain.models.config..")
                .check(CLASSES);
    }
}
