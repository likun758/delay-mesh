// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server.architecture;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.lang.ArchRule;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The dependencies allowed between DelayMesh modules.
 *
 * <p>A module may only name modules that are declared before it, so the allowed dependencies can
 * never form a cycle.
 */
final class ModuleRules {

    private static final String[] CONTRACTS = {"spi", "common", "observability"};
    private static final String[] CONTRACTS_AND_RPC = {"spi", "common", "observability", "rpc"};

    private final String rootPackage;
    private final Map<String, List<String>> allowed = new LinkedHashMap<>();

    /**
     * @param rootPackage the package that contains the packages of all modules
     */
    ModuleRules(String rootPackage) {
        this.rootPackage = rootPackage;
        module("spi");
        module("observability");
        module("common", "spi");
        module("rpc", CONTRACTS);
        for (String feature :
                List.of(
                        "storage.redis",
                        "cluster",
                        "timewheel",
                        "router",
                        "delivery",
                        "sink.http",
                        "sink.kafka",
                        "api")) {
            module(feature, CONTRACTS_AND_RPC);
        }
        module("server", allowed.keySet().toArray(String[]::new));
        module("testsupport", "spi", "common");
    }

    private void module(String name, String... dependencies) {
        for (String dependency : dependencies) {
            if (!allowed.containsKey(dependency)) {
                throw new IllegalArgumentException(name + " depends on undeclared " + dependency);
            }
        }
        allowed.put(name, List.of(dependencies));
    }

    List<String> packages() {
        return allowed.keySet().stream().map(this::packageOf).toList();
    }

    /** One rule for each module, and one that rejects classes outside of the known modules. */
    List<ArchRule> rules() {
        List<ArchRule> rules = new ArrayList<>();
        rules.add(
                classes()
                        .should()
                        .resideInAnyPackage(subpackages(allowed.keySet()))
                        .as("every class should belong to a known module"));
        allowed.forEach((module, dependencies) -> {
            List<String> permitted = new ArrayList<>(dependencies);
            permitted.add(module);
            rules.add(
                    classes()
                            .that()
                            .resideInAPackage(packageOf(module) + "..")
                            .should()
                            .onlyDependOnClassesThat(
                                    isExternal()
                                            .or(
                                                    JavaClass.Predicates.resideInAnyPackage(
                                                            subpackages(permitted))))
                            .as(module + " should only depend on modules " + dependencies)
                            .allowEmptyShould(true));
        });
        return rules;
    }

    private DescribedPredicate<JavaClass> isExternal() {
        return JavaClass.Predicates.resideOutsideOfPackage(rootPackage + "..");
    }

    private String[] subpackages(Iterable<String> modules) {
        List<String> patterns = new ArrayList<>();
        modules.forEach(module -> patterns.add(packageOf(module) + ".."));
        return patterns.toArray(String[]::new);
    }

    private String packageOf(String module) {
        return rootPackage + "." + module;
    }
}
