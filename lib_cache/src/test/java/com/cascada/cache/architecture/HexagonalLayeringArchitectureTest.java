package com.cascada.cache.architecture;

import com.cascada.cache.domain.ports.in.ExecuteCachedQueryUseCase;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.tngtech.archunit.core.domain.JavaClass.Predicates.simpleName;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.junit.jupiter.api.Assertions.assertFalse;

/** Enforces dependency direction and framework boundaries inside the cache module. */
class HexagonalLayeringArchitectureTest {

    private static JavaClasses moduleClasses;
    private static JavaClasses domainClasses;

    @BeforeAll
    static void importClasses() {
        ClassFileImporter importer = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .withImportOption(location -> !location.asURI().toString().contains("/test-classes/"));
        moduleClasses = importer.importPackages("com.cascada.cache");
        domainClasses = importer.importPackages("com.cascada.cache.domain");
    }

    /** Domain code must not depend on application or adapter code. */
    @Test
    void domainDoesNotDependOnAdapters() {
        noClasses().that().resideInAPackage("com.cascada.cache.domain..")
                .should().dependOnClassesThat().resideInAPackage("com.cascada.cache.infra..")
                .because("the domain is the innermost ring; dependencies may only point inwards")
                .check(moduleClasses);
    }

    /** Adapters depend on ports rather than domain service implementations. */
    @Test
    void adapterDoesNotDependOnApplicationService() {
        noClasses().that().resideInAPackage("com.cascada.cache.infra..")
                .should().dependOnClassesThat().resideInAPackage("com.cascada.cache.domain.services..")
                .because("adapters depend on ports, not on domain service implementations")
                .check(moduleClasses);
    }

    /** Ports contain contracts; results and exceptions have separate owners. */
    @Test
    void portsContainOnlyInterfaces() {
        classes().that().resideInAnyPackage(
                        "com.cascada.cache.domain.ports.in..",
                        "com.cascada.cache.domain.ports.out..")
                .and().areTopLevelClasses()
                .should().beInterfaces()
                .because("a port declares a contract; anything concrete belongs in service/ or adapter/")
                .check(moduleClasses);
    }

    @Test
    void cachedQueryContractsLiveWithInboundPorts() {
        classes().that().areInterfaces().and().areAssignableTo(ExecuteCachedQueryUseCase.class)
                .should().resideInAPackage("com.cascada.cache.domain.ports.in")
                .check(domainClasses);
    }

    /** The domain must not depend on frameworks, SQL libraries, or database APIs. */
    @Test
    void domainDoesNotDependOnAnyFramework() {
        noClasses()
                .should().dependOnClassesThat().resideInAnyPackage(
                        "org.springframework..",
                        "io.lettuce..",
                        "org.apache.spark..",
                        "org.apache.calcite..",
                        "org.apache.arrow..",
                        "io.fabric8..",
                        "net.sf.jsqlparser..",
                        "software.amazon.awssdk..",
                        "org.rocksdb..",
                        "tech.tablesaw..",
                        "com.fasterxml.jackson..",
                        "javax.persistence..",
                        "jakarta.persistence..",
                        "java.sql..")
                .check(domainClasses);
    }

    /** Domain dependencies are limited to cache/identity values and JDK types. */
    @Test
    void domainOnlyDependsOnJdkAndPlatformValueObjects() {
        noClasses()
                .should().dependOnClassesThat().resideOutsideOfPackages(
                        "com.cascada.cache.domain..",
                        "com.cascada.identity.domain..",
                        "java..")
                .check(domainClasses);
    }

    @Test
    void domainTypesAreGroupedBySubdomain() {
        assertFalse(domainClasses.stream().anyMatch(type -> type.getPackageName().equals("com.cascada.cache.domain")),
                "domain types must live in a cohesive domain subpackage");
        assertFalse(domainClasses.stream().anyMatch(type -> type.getPackageName().equals("com.cascada.cache.domain.services")),
                "cache services must live in a package for their responsibility");
    }

    @Test
    void exactCubeReadsAndWarmingUseSeparateStorageContracts() {
        noClasses().that().haveSimpleName("ExactCubeExecution")
                .should().dependOnClassesThat(simpleName("PublishExactCubePort")
                        .or(simpleName("ExactCubeStorePort")))
                .check(moduleClasses);
        noClasses().that().haveSimpleName("CertifiedBucketWarming")
                .should().dependOnClassesThat(simpleName("ReadExactCubePort")
                        .or(simpleName("ExactCubeStorePort")))
                .check(moduleClasses);
    }
}
