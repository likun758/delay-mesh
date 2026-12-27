// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.minimalpath;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

/** Check 5: other modules use the test support for their tests only. */
class ReleasedModulesTest {
    private static final Path ROOT = Path.of("..", "..", "..");
    private static final String TEST_SUPPORT = "delaymesh-test-support";

    @Test
    void useTheTestSupportForTestsOnly() throws Exception {
        List<String> wrong = new ArrayList<>();
        List<Path> modules = modules();
        assertTrue(modules.size() > 5, () -> "only found " + modules);
        for (Path module : modules) {
            NodeList dependencies =
                    DocumentBuilderFactory.newInstance()
                            .newDocumentBuilder()
                            .parse(module.resolve("pom.xml").toFile())
                            .getElementsByTagName("dependency");
            for (int i = 0; i < dependencies.getLength(); i++) {
                Element dependency = (Element) dependencies.item(i);
                if (text(dependency, "artifactId").equals(TEST_SUPPORT)
                        && !text(dependency, "scope").equals("test")) {
                    wrong.add(module.getFileName().toString());
                }
            }
        }
        assertEquals(List.of(), wrong);
    }

    private static List<Path> modules() throws IOException {
        try (var directories = Files.list(ROOT)) {
            return directories
                    .filter(d -> d.getFileName().toString().startsWith("delaymesh-"))
                    .filter(d -> Files.isRegularFile(d.resolve("pom.xml")))
                    .toList();
        }
    }

    private static String text(Element element, String name) {
        NodeList found = element.getElementsByTagName(name);
        return found.getLength() == 0 ? "" : found.item(0).getTextContent().trim();
    }
}
