package com.boletopay;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

import java.util.ArrayList;
import java.util.List;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

/**
 * Enforces the hexagonal layout. The legacy rules fail if the packages they target are empty. The per-context
 * rules loop over {@code MIGRATED}: {@code domainIsPure} and {@code migratedContextsUseLayout} fail on an empty
 * match (a typo in {@code MIGRATED}); the others tolerate contexts that have no matching classes.
 */
@AnalyzeClasses(packages = "com.boletopay", importOptions = ImportOption.DoNotIncludeTests.class)
class ArchitectureTest {

    private static final String ROOT = "com.boletopay.";
    private static final List<String> CONTEXTS = List.of("payment", "balance", "settlement");

    /** Contexts already on the ports-and-adapters layout. Grows one entry per migration commit. */
    private static final List<String> MIGRATED = List.of("shared", "settlement", "balance", "payment");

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
            .should().dependOnClassesThat().resideInAnyPackage(DOMAIN_FORBIDDEN);

    @ArchTest
    static final ArchRule applicationHasNoAdapterTech = noClasses()
            .that().resideInAPackage("..application..")
            .should().dependOnClassesThat().resideInAnyPackage(APPLICATION_FORBIDDEN);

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
                        .check(classes);
                if (MIGRATED.contains(x)) {
                    // Inbound adapters and config never reach another context.
                    noClasses()
                            .that().resideInAnyPackage(ROOT + x + ".adapter.in..", ROOT + x + ".config..")
                            .should().dependOnClassesThat().resideInAPackage(other)
                            .allowEmptyShould(true)
                            .check(classes);
                    // Outbound adapters reach another context only through its inbound ports and domain types.
                    noClasses()
                            .that().resideInAPackage(ROOT + x + ".adapter.out..")
                            .should().dependOnClassesThat(
                                    JavaClass.Predicates.resideInAPackage(other)
                                            .and(JavaClass.Predicates.resideOutsideOfPackages(
                                                    ROOT + y + ".application.port.in..", ROOT + y + ".domain..")))
                            .allowEmptyShould(true)
                            .check(classes);
                }
                // Only X's infrastructure.adapter package may reach Y ...
                if (classes.stream().anyMatch(c -> c.getPackageName().startsWith(ROOT + x + ".infrastructure"))) {
                    noClasses()
                            .that().resideInAPackage(ROOT + x + ".infrastructure..")
                            .and().resideOutsideOfPackage(ROOT + x + ".infrastructure.adapter..")
                            .should().dependOnClassesThat().resideInAPackage(other)
                            .check(classes);
                }
                // ... and then never into Y's infrastructure (Y's application and domain types are fine).
                // Only contexts that have an adapter package (payment) are subject to this one.
                String adapters = ROOT + x + ".infrastructure.adapter..";
                if (classes.stream().anyMatch(c -> c.getPackageName().startsWith(ROOT + x + ".infrastructure.adapter"))) {
                    noClasses()
                            .that().resideInAPackage(adapters)
                            .should().dependOnClassesThat().resideInAPackage(ROOT + y + ".infrastructure..")
                            .check(classes);
                }
            }
        }
    }

    @ArchTest
    static void domainIsPure(JavaClasses classes) {
        for (String ctx : MIGRATED) {
            String c = ROOT + ctx + ".";
            classes()
                    .that().resideInAPackage(c + "domain..")
                    .should().onlyDependOnClassesThat()
                    .resideInAnyPackage("java..", c + "domain..", ROOT + "shared.domain..")
                    .check(classes);
        }
    }

    @ArchTest
    static void applicationNeverSeesAdaptersOrConfig(JavaClasses classes) {
        for (String ctx : MIGRATED) {
            String c = ROOT + ctx + ".";
            noClasses()
                    .that().resideInAPackage(c + "application..")
                    .should().dependOnClassesThat()
                    .resideInAnyPackage(c + "adapter..", c + "config..", ROOT + "*.adapter..")
                    .allowEmptyShould(true)
                    .check(classes);
        }
    }

    @ArchTest
    static void inboundAdaptersUsePortsOnly(JavaClasses classes) {
        for (String ctx : MIGRATED) {
            String c = ROOT + ctx + ".";
            noClasses()
                    .that().resideInAPackage(c + "adapter.in..")
                    .should().dependOnClassesThat()
                    .resideInAnyPackage(c + "application.service..", c + "adapter.out..")
                    .allowEmptyShould(true)
                    .check(classes);
        }
    }

    @ArchTest
    static void onlyConfigSeesServices(JavaClasses classes) {
        for (String ctx : MIGRATED) {
            String c = ROOT + ctx + ".";
            noClasses()
                    .that().resideOutsideOfPackages(c + "config..", c + "application.service..")
                    .should().dependOnClassesThat().resideInAPackage(c + "application.service..")
                    .allowEmptyShould(true)
                    .check(classes);
        }
    }

    @ArchTest
    static void migratedContextsUseLayout(JavaClasses classes) {
        for (String ctx : MIGRATED) {
            String c = ROOT + ctx + ".";
            List<String> allowed = new ArrayList<>(List.of(
                    c + "domain..", c + "application.port.in..", c + "application.port.out..",
                    c + "application.service..", c + "adapter.in..", c + "adapter.out..", c + "config.."));
            if (ctx.equals("shared")) {
                allowed.addAll(List.of(c + "adapter.kafka..", c + "messaging.."));
            }
            classes()
                    .that().resideInAPackage(ROOT + ctx + "..")
                    .should().resideInAnyPackage(allowed.toArray(String[]::new))
                    .check(classes);
        }
    }

    @ArchTest
    static final ArchRule legacyPackagesAreEmpty = classes()
            .should().resideInAnyPackage(
                    "com.boletopay",
                    ROOT + "shared..", ROOT + "mockprovider..",
                    ROOT + "payment.domain..", ROOT + "payment.application..", ROOT + "payment.infrastructure..",
                    ROOT + "balance.domain..", ROOT + "balance.application..", ROOT + "balance.infrastructure..",
                    ROOT + "settlement.domain..", ROOT + "settlement.application..",
                    ROOT + "settlement.infrastructure..",
                    ROOT + "settlement.application.port..", ROOT + "settlement.application.service..",
                    ROOT + "settlement.adapter..", ROOT + "settlement.config..",
                    ROOT + "balance.application.port..", ROOT + "balance.application.service..",
                    ROOT + "balance.adapter..",
                    ROOT + "payment.adapter..", ROOT + "payment.config..");

    @ArchTest
    static final ArchRule nobodyUsesTheMockProvider = noClasses()
            .that().resideOutsideOfPackage(ROOT + "mockprovider..")
            .should().dependOnClassesThat().resideInAPackage(ROOT + "mockprovider..");

    @ArchTest
    static final ArchRule noCyclesBetweenContexts = slices()
            .matching(ROOT + "(payment|balance|settlement)..")
            .should().beFreeOfCycles();
}
