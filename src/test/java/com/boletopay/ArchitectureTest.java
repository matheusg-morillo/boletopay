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
 * Enforces the ports and adapters layout. Every context is split into {@code domain}, {@code application}
 * ({@code port.in}, {@code port.out}, {@code service}), {@code adapter.in}, {@code adapter.out} and {@code config}.
 * <ul>
 *   <li>{@code domainIsPure}: domain code depends only on the JDK, its own domain and {@code shared.domain}.</li>
 *   <li>{@code applicationNeverSeesAdaptersOrConfig} and {@code applicationHasNoAdapterTech}: the application
 *       layer reaches no adapter, no config and no framework or driver technology.</li>
 *   <li>{@code inboundAdaptersUsePortsOnly}: inbound adapters call use cases through {@code port.in}, never a
 *       service or an outbound adapter.</li>
 *   <li>{@code onlyConfigSeesServices}: only {@code config} (and the services themselves) touch a service class.</li>
 *   <li>{@code contextsMeetOnlyThroughPorts}: domain, application, inbound adapters and config never reach another
 *       context. An outbound adapter reaches another context only through its {@code port.in} or {@code domain}.</li>
 *   <li>{@code layoutIsPortsAndAdapters}: every class lives in one of the layout packages.</li>
 *   <li>{@code nobodyUsesTheMockProvider} and {@code noCyclesBetweenContexts}.</li>
 * </ul>
 * The per-context rules loop over every context and fail on an empty match only where a context must have
 * classes ({@code domainIsPure}, {@code layoutIsPortsAndAdapters}).
 */
@AnalyzeClasses(packages = "com.boletopay", importOptions = ImportOption.DoNotIncludeTests.class)
class ArchitectureTest {

    private static final String ROOT = "com.boletopay.";
    private static final List<String> BOUNDED_CONTEXTS = List.of("payment", "balance", "settlement");
    private static final List<String> CONTEXTS = List.of("payment", "balance", "settlement", "shared");

    private static final String[] APPLICATION_FORBIDDEN = {
            "org.springframework.jdbc..", "org.springframework.kafka..", "org.springframework.web..",
            "org.springframework.http..", "org.apache.kafka..", "com.fasterxml..",
            "io.github.resilience4j..", "io.swagger..", "jakarta..", "..adapter.."};

    @ArchTest
    static final ArchRule applicationHasNoAdapterTech = noClasses()
            .that().resideInAPackage("..application..")
            .should().dependOnClassesThat().resideInAnyPackage(APPLICATION_FORBIDDEN);

    @ArchTest
    static void contextsMeetOnlyThroughPorts(JavaClasses classes) {
        for (String x : BOUNDED_CONTEXTS) {
            for (String y : BOUNDED_CONTEXTS) {
                if (x.equals(y)) {
                    continue;
                }
                String other = ROOT + y + "..";
                // Outside its outbound adapters, X never sees Y at all.
                noClasses()
                        .that().resideInAPackage(ROOT + x + "..")
                        .and().resideOutsideOfPackage(ROOT + x + ".adapter.out..")
                        .should().dependOnClassesThat().resideInAPackage(other)
                        .check(classes);
                // X's outbound adapters reach Y only through its inbound ports and domain types.
                noClasses()
                        .that().resideInAPackage(ROOT + x + ".adapter.out..")
                        .should().dependOnClassesThat(
                                JavaClass.Predicates.resideInAPackage(other)
                                        .and(JavaClass.Predicates.resideOutsideOfPackages(
                                                ROOT + y + ".application.port.in..", ROOT + y + ".domain..")))
                        .allowEmptyShould(true)
                        .check(classes);
            }
        }
    }

    @ArchTest
    static void domainIsPure(JavaClasses classes) {
        for (String ctx : CONTEXTS) {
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
        for (String ctx : CONTEXTS) {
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
        for (String ctx : CONTEXTS) {
            String c = ROOT + ctx + ".";
            noClasses()
                    .that().resideInAPackage(c + "adapter.in..")
                    .should().dependOnClassesThat()
                    .resideInAnyPackage(ROOT + "*.application.port.out..", ROOT + "*.application.service..",
                            ROOT + "*.adapter.out..")
                    .allowEmptyShould(true)
                    .check(classes);
        }
    }

    @ArchTest
    static void onlyConfigSeesServices(JavaClasses classes) {
        for (String ctx : CONTEXTS) {
            String c = ROOT + ctx + ".";
            noClasses()
                    .that().resideOutsideOfPackages(c + "config..", c + "application.service..")
                    .should().dependOnClassesThat().resideInAPackage(c + "application.service..")
                    .allowEmptyShould(true)
                    .check(classes);
        }
    }

    @ArchTest
    static void layoutIsPortsAndAdapters(JavaClasses classes) {
        List<String> allowed = new ArrayList<>(List.of("com.boletopay", ROOT + "mockprovider..",
                ROOT + "shared.messaging..", ROOT + "shared.adapter.kafka.."));
        for (String ctx : CONTEXTS) {
            String c = ROOT + ctx + ".";
            allowed.addAll(List.of(
                    c + "domain..", c + "application.port.in..", c + "application.port.out..",
                    c + "application.service..", c + "adapter.in..", c + "adapter.out..", c + "config.."));
        }
        classes()
                .should().resideInAnyPackage(allowed.toArray(String[]::new))
                .check(classes);
    }

    @ArchTest
    static final ArchRule nobodyUsesTheMockProvider = noClasses()
            .that().resideOutsideOfPackage(ROOT + "mockprovider..")
            .should().dependOnClassesThat().resideInAPackage(ROOT + "mockprovider..");

    @ArchTest
    static final ArchRule noCyclesBetweenContexts = slices()
            .matching(ROOT + "(payment|balance|settlement)..")
            .should().beFreeOfCycles();
}
