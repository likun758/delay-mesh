// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.common.DelayMeshException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.function.Function;
import org.springframework.http.HttpInputMessage;
import org.springframework.http.HttpOutputMessage;
import org.springframework.http.MediaType;
import org.springframework.http.converter.HttpMessageConverter;

/**
 * Reads the body of a request. Never keeps more than the largest allowed body in memory, even if
 * the caller does not announce its size.
 */
final class BodyReader<T> implements HttpMessageConverter<T> {
    private final Class<T> type;
    private final int maxKilobytes;
    private final Function<String, T> parser;

    /**
     * @param parser converts the text, and throws a {@link DelayMeshException} if it is invalid
     */
    BodyReader(Class<T> type, int maxKilobytes, Function<String, T> parser) {
        this.type = type;
        this.maxKilobytes = maxKilobytes;
        this.parser = parser;
    }

    @Override
    public boolean canRead(Class<?> wanted, MediaType mediaType) {
        return wanted == type
                && (mediaType == null || MediaType.APPLICATION_JSON.includes(mediaType));
    }

    @Override
    public boolean canWrite(Class<?> wanted, MediaType mediaType) {
        return false;
    }

    @Override
    public List<MediaType> getSupportedMediaTypes() {
        return List.of(MediaType.APPLICATION_JSON);
    }

    @Override
    public T read(Class<? extends T> wanted, HttpInputMessage input) throws IOException {
        int maxBytes = maxKilobytes * 1024;
        if (input.getHeaders().getContentLength() > maxBytes) {
            throw tooLarge();
        }
        byte[] body = input.getBody().readNBytes(maxBytes + 1);
        if (body.length > maxBytes) {
            throw tooLarge();
        }
        return parser.apply(decode(body));
    }

    private DelayMeshException tooLarge() {
        return InvalidRequests.tooLarge("the body must not be larger than " + maxKilobytes + " KB");
    }

    private static String decode(byte[] body) {
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(body)).toString();
        } catch (CharacterCodingException e) {
            throw InvalidRequests.invalid("the body is not valid UTF-8");
        }
    }

    @Override
    public void write(T request, MediaType contentType, HttpOutputMessage output) {
        throw new UnsupportedOperationException();
    }
}
