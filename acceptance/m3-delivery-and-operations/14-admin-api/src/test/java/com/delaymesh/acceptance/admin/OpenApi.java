// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.yaml.snakeyaml.Yaml;
import tools.jackson.databind.JsonNode;

/** Checks responses against the OpenAPI file, as far as that file uses the features of OpenAPI. */
final class OpenApi {
    private static final Map<String, Object> DOCUMENT = load();

    private OpenApi() {}

    private static Map<String, Object> load() {
        try {
            Path file = Path.of("../../../openapi/delaymesh-v1.yaml");
            return map(textKeys(new Yaml().load(Files.readString(file))));
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    /** YAML reads a status code without quotes as a number. */
    private static Object textKeys(Object value) {
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> result = new LinkedHashMap<>();
            map.forEach((key, child) -> result.put(String.valueOf(key), textKeys(child)));
            return result;
        }
        return value instanceof List<?> list
                ? list.stream().map(OpenApi::textKeys).toList()
                : value;
    }

    @SuppressWarnings("unchecked") // The YAML parser only creates maps with strings as keys here.
    private static Map<String, Object> map(Object value) {
        return (Map<String, Object>) value;
    }

    /** Returns a child, following references. */
    private static Map<String, Object> child(Map<String, Object> parent, String name) {
        Map<String, Object> found = map(parent.get(name));
        while (found != null && found.get("$ref") instanceof String reference) {
            Map<String, Object> target = DOCUMENT;
            for (String part : reference.substring(2).split("/")) {
                target = map(target.get(part));
            }
            found = target;
        }
        return found;
    }

    /** Checks the response to a request, whose path is written as in the document. */
    static void check(String method, String template, Node.Reply response) {
        Map<String, Object> operation =
                child(child(child(DOCUMENT, "paths"), template), method.toLowerCase());
        assertNotNull(operation, () -> method + " " + template + " is not documented");
        String status = Integer.toString(response.status());
        Map<String, Object> documented = child(child(operation, "responses"), status);
        assertNotNull(documented, () -> method + " " + template + " returned " + status);
        Map<String, Object> headers = child(documented, "headers");
        assertTrue(
                headers != null && headers.containsKey("X-Request-Id"),
                () -> "X-Request-Id is not documented for " + status);
        for (String name : headers.keySet()) {
            if (Boolean.TRUE.equals(child(headers, name).get("required"))) {
                assertTrue(response.headers().firstValue(name).isPresent(), name);
            }
        }
        String type = response.headers().firstValue("Content-Type").orElse("");
        assertTrue(type.startsWith("application/json"), type);
        validate(
                child(child(child(documented, "content"), "application/json"), "schema"),
                response.body());
    }

    private static void validate(Map<String, Object> schema, JsonNode value) {
        if (value.isNull()) {
            assertEquals(true, schema.get("nullable"), () -> "null does not match " + schema);
            return;
        }
        switch (String.valueOf(schema.get("type"))) {
            case "array" -> {
                assertTrue(value.isArray(), () -> value + " is not an array");
                value.forEach(item -> validate(child(schema, "items"), item));
            }
            case "boolean" -> assertTrue(value.isBoolean(), () -> value + " is not a boolean");
            case "object" -> validateObject(schema, value);
            case "string" -> assertTrue(value.isString(), () -> value + " is not a string");
            case "integer" ->
                    assertTrue(value.isIntegralNumber(), () -> value + " is not an integer");
            default -> throw new AssertionError("unexpected type in " + schema);
        }
        if (schema.get("enum") instanceof List<?> allowed) {
            assertTrue(allowed.contains(value.stringValue()), () -> value + " is not documented");
        }
    }

    private static void validateObject(Map<String, Object> schema, JsonNode value) {
        assertTrue(value.isObject(), () -> value + " is not an object");
        Map<String, Object> properties = child(schema, "properties");
        List<?> required = (List<?>) schema.get("required");
        assertNotNull(required, () -> "nothing is required in " + schema);
        required.forEach(name -> assertTrue(value.has((String) name), () -> name + " is missing"));
        for (String name : value.propertyNames()) {
            assertFalse(properties.get(name) == null, () -> name + " is not documented");
            validate(child(properties, name), value.get(name));
        }
    }
}
