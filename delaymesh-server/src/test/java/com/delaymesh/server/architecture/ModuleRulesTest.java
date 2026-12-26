// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server.architecture;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Proves that {@link ModuleRules} rejects violations, using the classes in {@code fixture}. */
class ModuleRulesTest {

    @ParameterizedTest
    @CsvSource({
        "spiusescommon, spi should only depend on modules []",
        "observabilityusesspi, observability should only depend on modules []",
        "commonusesobservability, common should only depend on modules [spi]",
        "featureusesfeature, 'timewheel should only depend on modules [spi, common, observability, rpc]'",
        "featureusesplugin, 'router should only depend on modules [spi, common, observability, rpc]'",
        "featureusesserver, 'api should only depend on modules [spi, common, observability, rpc]'",
        "unknownmodule, every class should belong to a known module",
    })
    void rejectsViolation(String fixture, String brokenRule) {
        assertEquals(List.of(brokenRule), brokenRules(fixture));
    }

    @ParameterizedTest
    @CsvSource("productionusestestsupport")
    void rejectsTestSupportInProductionCode(String fixture) {
        assertEquals(1, brokenRules(fixture).size());
    }

    @ParameterizedTest
    @CsvSource("allowed")
    void acceptsAllowedDependency(String fixture) {
        assertEquals(List.of(), brokenRules(fixture));
    }

    private static List<String> brokenRules(String fixture) {
        String rootPackage = ModuleRulesTest.class.getPackageName() + ".fixture." + fixture;
        JavaClasses classes = new ClassFileImporter().importPackages(rootPackage);
        return new ModuleRules(rootPackage)
                .rules().stream()
                        .map(rule -> rule.evaluate(classes))
                        .filter(result -> result.hasViolation())
                        .map(result -> result.getFailureReport().toString())
                        .map(report -> report.replaceAll("(?s).*Rule '(.*?)' was violated.*", "$1"))
                        .toList();
    }
}
