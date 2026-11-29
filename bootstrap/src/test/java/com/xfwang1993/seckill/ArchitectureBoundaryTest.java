package com.xfwang1993.seckill;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.Test;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

class ArchitectureBoundaryTest {
    private static final String BASE = "com.xfwang1993.seckill";
    private static final JavaClasses PRODUCTION = new ClassFileImporter()
            .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .importPackages(BASE);

    @Test
    void domainIsPureJava() {
        classes().that().resideInAPackage(BASE + ".domain..")
                .should().onlyDependOnClassesThat().resideInAnyPackage("java..", "javax.crypto..", BASE + ".domain..")
                .check(PRODUCTION);
    }

    @Test
    void useCasesOnlyDependOnDomainAndJava() {
        classes().that().resideInAPackage(BASE + ".application..")
                .should().onlyDependOnClassesThat().resideInAnyPackage("java..", "javax.crypto..", BASE + ".domain..", BASE + ".application..")
                .check(PRODUCTION);
    }

    @Test
    void adaptersCannotDependOnEachOtherOrBootstrap() {
        String api = BASE + ".api..";
        String infrastructure = BASE + ".infrastructure..";
        String integrationsWiring = BASE + ".integrations..";
        noClasses().that().resideInAPackage(api).should().dependOnClassesThat()
                .resideInAnyPackage(infrastructure, BASE, integrationsWiring).check(PRODUCTION);
        noClasses().that().resideInAPackage(infrastructure).should().dependOnClassesThat()
                .resideInAnyPackage(api, BASE, integrationsWiring).check(PRODUCTION);
    }
}
