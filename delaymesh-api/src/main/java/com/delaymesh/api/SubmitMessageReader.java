// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.api.generated.model.SubmitMessageRequest;
import com.delaymesh.common.DelayMeshException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.springframework.http.HttpInputMessage;
import org.springframework.http.HttpOutputMessage;
import org.springframework.http.MediaType;
import org.springframework.http.converter.HttpMessageConverter;

/**
 * Reads the body of a submission. Never keeps more than the largest allowed body in memory, even if
 * the caller does not announce its size.
 */
final class SubmitMessageReader implements HttpMessageConverter<SubmitMessageRequest> {
    private static final int MAX_BYTES = 128 * 1024;

    @Override
    public boolean canRead(Class<?> type, MediaType mediaType) {
        return type == SubmitMessageRequest.class
                && (mediaType == null || MediaType.APPLICATION_JSON.includes(mediaType));
    }

    @Override
    public boolean canWrite(Class<?> type, MediaType mediaType) {
        return false;
    }

    @Override
    public List<MediaType> getSupportedMediaTypes() {
        return List.of(MediaType.APPLICATION_JSON);
    }

    @Override
    public SubmitMessageRequest read(
            Class<? extends SubmitMessageRequest> type, HttpInputMessage input) throws IOException {
        if (input.getHeaders().getContentLength() > MAX_BYTES) {
            throw tooLarge();
        }
        byte[] body = input.getBody().readNBytes(MAX_BYTES + 1);
        if (body.length > MAX_BYTES) {
            throw tooLarge();
        }
        return SubmitMessageParser.parse(decode(body));
    }

    private static DelayMeshException tooLarge() {
        return InvalidRequests.tooLarge("the body must not be larger than 128 KB");
    }

    private static String decode(byte[] body) {
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(body)).toString();
        } catch (CharacterCodingException e) {
            throw InvalidRequests.invalid("the body is not valid UTF-8");
        }
    }

    @Override
    public void write(
            SubmitMessageRequest request, MediaType contentType, HttpOutputMessage output) {
        throw new UnsupportedOperationException();
    }
}
