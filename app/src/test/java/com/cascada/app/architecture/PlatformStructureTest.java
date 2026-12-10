package com.cascada.app.architecture;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.Test;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.assertj.core.api.Assertions.assertThat;

class PlatformStructureTest {
    private static final JavaClasses PLATFORM = new ClassFileImporter()
            .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .withImportOption(location -> !location.asURI().toString().contains("/test-classes/"))
            .withImportOption(location -> !location.asURI().toString().contains("/com/cascada/cache/fixture/"))
            .importPackages("com.cascada");

    @Test
    void authoredTypesHaveTheirOwnFiles() {
        assertThat(PLATFORM.stream()
                .filter(type -> !type.getPackageName().startsWith("com.cascada.app.adapter.in.grpc.protocol"))
                .filter(type -> type.getName().contains("$") && !type.getName().matches(".*\\$\\d+"))
                .filter(type -> !isRecordBuilder(type))
                .map(type -> type.getName())).isEmpty();
    }

    private static boolean isRecordBuilder(JavaClass type) {
        return type.getEnclosingClass()
                .filter(JavaClass::isRecord)
                .filter(record -> type.getSimpleName().equals(record.getSimpleName() + "Builder"))
                .flatMap(record -> record.tryGetMethod("builder"))
                .filter(factory -> factory.getRawReturnType().equals(type))
                .isPresent();
    }

    @Test
    void domainsDependOnTheirOwnCoreAndPublishedContracts() {
        noClasses().that().resideInAPackage("com.cascada.*.domain..")
                .should().dependOnClassesThat().resideInAnyPackage(
                        "com.cascada.*.infra..", "com.cascada.app.app..",
                        "com.cascada.app.adapter.in.grpc.protocol..", "com.cascada.app.bootstrap..")
                .check(PLATFORM);
    }

    @Test
    void productionTypesUseTheCapabilityLayers() {
        assertThat(PLATFORM.stream()
                .filter(type -> !type.getPackageName().startsWith("com.cascada.app.adapter.in.grpc.protocol"))
                .filter(type -> !type.getPackageName().matches(
                        "com\\.cascada\\.[^.]+\\.(domain|infra|app|bootstrap)(\\..+)?"))
                .map(type -> type.getName())).isEmpty();
    }

    @Test
    void coreDoesNotDependOnAdapterTechnologies() {
        noClasses().that().resideInAPackage("com.cascada.*.domain..")
                .should().dependOnClassesThat().resideInAnyPackage(
                        "com.fasterxml.jackson..", "io.grpc..", "io.lettuce..", "io.fabric8..",
                        "org.apache.arrow..", "org.apache.calcite..", "org.apache.hadoop..",
                        "org.apache.parquet..", "org.apache.spark..", "io.delta..", "org.agrona..",
                        "org.springframework..", "jakarta.persistence..", "java.sql..")
                .check(PLATFORM);
    }

    @Test
    void fabricUsesItsOwnPortsForExternalConfigurationLogic() {
        noClasses().that().resideInAPackage("com.cascada.fabric..")
                .should().dependOnClassesThat().resideInAPackage("com.cascada.sparkconfig.domain.services..")
                .check(PLATFORM);
    }
}
