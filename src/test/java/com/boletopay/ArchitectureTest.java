package com.boletopay;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

import java.util.List;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

/**
 * Enforces the hexagonal layout. Rules pass vacuously until the target packages exist
 * ({@code allowEmptyShould(true)}); they are tightened once the move is complete.
 */
@AnalyzeClasses(packages = "com.boletopay", importOptions = ImportOption.DoNotIncludeTests.class)
class ArchitectureTest {

    private static final String ROOT = "com.boletopay.";
    private static final List<String> CONTEXTS = List.of("payment", "balance", "settlement");

    private static final String[] DOMAIN_FORBIDDEN = {
            "org.springframework..", "org.apache.kafka..", "com.fasterxml..", "jakarta..",
            "io.github.resilience4j..", "io.swagger..", "java.sql..", "javax.sql.."};

    private static final String[] APPLICATION_FORBIDDEN = {
            "org.springframework.jdbc..", "org.springframework.kafka..", "org.springframework.web..",
            "org.springframework.http..", "org.apache.kafka..", "com.fasterxml..",
            "io.github.resilience4j..", "io.swagger..", "jakarta..", "..infrastructure.."};

    @ArchTest
    static final ArchRule domainIsFrameworkFree = noClasses()
            .that().resideInAPackage("..domain..")
            .should().dependOnClassesThat().resideInAnyPackage(DOMAIN_FORBIDDEN)
            .allowEmptyShould(true);

    @ArchTest
    static final ArchRule applicationHasNoAdapterTech = noClasses()
            .that().resideInAPackage("..application..")
            .should().dependOnClassesThat().resideInAnyPackage(APPLICATION_FORBIDDEN)
            .allowEmptyShould(true);

    @ArchTest
    static void contextsOnlyMeetThroughAdapters(JavaClasses classes) {
        for (String x : CONTEXTS) {
            for (String y : CONTEXTS) {
                if (x.equals(y)) {
                    continue;
                }
                String other = ROOT + y + "..";
                // The core of X never sees Y at all.
                noClasses()
                        .that().resideInAnyPackage(ROOT + x + ".domain..", ROOT + x + ".application..")
                        .should().dependOnClassesThat().resideInAPackage(other)
                        .allowEmptyShould(true)
                        .check(classes);
                // Only X's infrastructure.adapter package may reach Y ...
                noClasses()
                        .that().resideInAPackage(ROOT + x + ".infrastructure..")
                        .and().resideOutsideOfPackage(ROOT + x + ".infrastructure.adapter..")
                        .should().dependOnClassesThat().resideInAPackage(other)
                        .allowEmptyShould(true)
                        .check(classes);
                // ... and then only through Y's application layer.
                noClasses()
                        .that().resideInAPackage(ROOT + x + ".infrastructure.adapter..")
                        .should().dependOnClassesThat().resideInAnyPackage(
                                ROOT + y + ".domain..", ROOT + y + ".infrastructure..")
                        .allowEmptyShould(true)
                        .check(classes);
            }
        }
    }

    @ArchTest
    static final ArchRule nobodyUsesTheMockProvider = noClasses()
            .that().resideOutsideOfPackage(ROOT + "mockprovider..")
            .should().dependOnClassesThat().resideInAPackage(ROOT + "mockprovider..")
            .allowEmptyShould(true);

    @ArchTest
    static final ArchRule noCyclesBetweenContexts = slices()
            .matching(ROOT + "(payment|balance|settlement)..")
            .should().beFreeOfCycles()
            .allowEmptyShould(true);
}
