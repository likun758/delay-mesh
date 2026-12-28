// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.spi.InvalidConfigException;
import java.util.List;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.exc.InputCoercionException;
import tools.jackson.core.exc.StreamReadException;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.cfg.CoercionAction;
import tools.jackson.databind.cfg.CoercionInputShape;
import tools.jackson.databind.cfg.EnumFeature;
import tools.jackson.databind.exc.UnrecognizedPropertyException;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.type.LogicalType;

/**
 * Converts a {@code sink_config} to the type that the sink expects. Nothing is adapted: a number in
 * quotes is not a number, and an unknown field is an error.
 */
final class SinkConfigReader {
    private static final JsonMapper JSON = createMapper();

    private SinkConfigReader() {}

    private static JsonMapper createMapper() {
        JsonFactory factory =
                JsonFactory.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();
        return JsonMapper.builder(factory)
                .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
                .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(EnumFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
                .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
                .withCoercionConfigDefaults(config ->
                        config.setCoercion(CoercionInputShape.EmptyString, CoercionAction.Fail)
                                .setCoercion(CoercionInputShape.EmptyArray, CoercionAction.Fail))
                .withCoercionConfig(
                        LogicalType.Textual,
                        config ->
                                config.setCoercion(CoercionInputShape.Integer, CoercionAction.Fail)
                                        .setCoercion(CoercionInputShape.Float, CoercionAction.Fail)
                                        .setCoercion(
                                                CoercionInputShape.Boolean, CoercionAction.Fail))
                .build();
    }

    /**
     * Converts a configuration.
     *
     * @throws InvalidConfigException if it does not fit. The message names the field, but does not
     *     contain any value
     */
    static <C> C read(String json, Class<C> type) throws InvalidConfigException {
        C config;
        try {
            config = JSON.readValue(json, type);
        } catch (UnrecognizedPropertyException e) {
            // Its name comes from the caller.
            throw new InvalidConfigException("sink_config has an unknown field");
        } catch (InputCoercionException e) {
            // The JSON is valid, but a number is too large for the field.
            throw new InvalidConfigException(describe(e.getPath()));
        } catch (StreamReadException e) {
            throw new InvalidConfigException(
                    "sink_config is not valid JSON, or has a duplicate field");
        } catch (JacksonException e) {
            throw new InvalidConfigException(describe(e.getPath()));
        }
        if (config == null) {
            throw new InvalidConfigException("sink_config must be a JSON object");
        }
        return config;
    }

    /** Only names the outermost field: further down, there may be the keys of a map. */
    private static String describe(List<JacksonException.Reference> path) {
        String field = path.isEmpty() ? null : path.getFirst().getPropertyName();
        return field == null
                ? "sink_config is not valid"
                : "sink_config." + field + " is missing, or has a wrong type or value";
    }
}
