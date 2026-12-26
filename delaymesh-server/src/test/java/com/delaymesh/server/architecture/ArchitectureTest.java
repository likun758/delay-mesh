// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server.architecture;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** Checks the production code of all modules against {@link ModuleRules}. */
class ArchitectureTest {

    private static final String ROOT_PACKAGE = "com.delaymesh";
    private static final ModuleRules MODULES = new ModuleRules(ROOT_PACKAGE);
    private static final JavaClasses PRODUCTION_CLASSES =
            new ClassFileImporter()
                    .withImportOption(new ImportOption.DoNotIncludeTests())
                    .importPackages(ROOT_PACKAGE);

    static List<ArchRule> rules() {
        return MODULES.rules();
    }

    @ParameterizedTest
    @MethodSource("rules")
    void productionCodeFollowsModuleRules(ArchRule rule) {
        rule.check(PRODUCTION_CLASSES);
    }

    /** Without this, a module missing from the classpath would pass every rule unnoticed. */
    @Test
    void everyModuleIsChecked() {
        for (String modulePackage : MODULES.packages()) {
            assertTrue(
                    PRODUCTION_CLASSES.stream()
                            .anyMatch(c -> c.getPackageName().startsWith(modulePackage)),
                    () -> "No classes found in " + modulePackage);
        }
    }
}
