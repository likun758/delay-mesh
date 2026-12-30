// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.domainmodel;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.TreeSet;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

/** Check 9: what the four modules depend on, in their classes and in their Maven files. */
class ModuleDependenciesTest {

    @ParameterizedTest
    @CsvSource({
        "com.delaymesh.spi, ''",
        "com.delaymesh.observability, io.micrometer..;org.slf4j..",
        "com.delaymesh.common, com.delaymesh.spi..",
        "com.delaymesh.testsupport, com.delaymesh.spi..;com.delaymesh.common..;org.junit..;"
                + "org.opentest4j..;org.apiguardian.."
    })
    void classesOnlyUseAllowedPackages(String module, String others) {
        JavaClasses imported = new ClassFileImporter().importPackages(module);
        assertTrue(imported.size() > 1, () -> "No classes in " + module);
        Set<String> allowed = new TreeSet<>(Set.of("java..", module + ".."));
        for (String other : others.split(";")) {
            if (!other.isEmpty()) {
                allowed.add(other);
            }
        }
        classes()
                .should()
                .onlyDependOnClassesThat()
                .resideInAnyPackage(allowed.toArray(String[]::new))
                .check(imported);
    }

    /**
     * Libraries that only the tests of a module use are not restricted. The two of observability
     * come with iteration 13.
     */
    @ParameterizedTest
    @CsvSource({
        "delaymesh-spi, ''",
        "delaymesh-observability, io.micrometer:micrometer-core org.slf4j:slf4j-api",
        "delaymesh-common, com.delaymesh:delaymesh-spi",
        "delaymesh-test-support, com.delaymesh:delaymesh-common com.delaymesh:delaymesh-spi"
    })
    void mavenFilesOnlyHaveAllowedDependencies(String module, String allowed) throws Exception {
        Path pom = Path.of("..", "..", "..", module, "pom.xml");
        assertTrue(Files.isRegularFile(pom), () -> "Missing " + pom.toAbsolutePath());
        Document document =
                DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(pom.toFile());
        NodeList dependencies = document.getElementsByTagName("dependency");
        Set<String> found = new TreeSet<>();
        for (int i = 0; i < dependencies.getLength(); i++) {
            Element dependency = (Element) dependencies.item(i);
            String group = child(dependency, "groupId");
            boolean junit =
                    module.equals("delaymesh-test-support") && group.startsWith("org.junit.");
            if (!child(dependency, "scope").equals("test") && !junit) {
                found.add(group + ":" + child(dependency, "artifactId"));
            }
        }
        found.removeAll(Set.of(allowed.split(" ")));
        assertEquals(Set.of(), found);
    }

    private static String child(Element element, String name) {
        for (Node node = element.getFirstChild(); node != null; node = node.getNextSibling()) {
            if (node.getNodeName().equals(name)) {
                return node.getTextContent().trim();
            }
        }
        return "";
    }
}
