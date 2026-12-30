// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.api.generated.model.SubmitMessageRequest;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpInputMessage;
import org.springframework.http.MediaType;

class BodyReaderTest {
    private static final int LIMIT = 128 * 1024;

    private final BodyReader<SubmitMessageRequest> reader =
            new BodyReader<>(SubmitMessageRequest.class, 128, SubmitMessageParser::parse);
    private final HttpHeaders headers = new HttpHeaders();

    private SubmitMessageRequest read(InputStream body) throws IOException {
        return reader.read(
                SubmitMessageRequest.class,
                new HttpInputMessage() {
                    @Override
                    public InputStream getBody() {
                        return body;
                    }

                    @Override
                    public HttpHeaders getHeaders() {
                        return headers;
                    }
                });
    }

    private void assertFails(ErrorCode code, InputStream body) {
        assertEquals(code, assertThrows(DelayMeshException.class, () -> read(body)).code());
    }

    private static InputStream paddedTo(int bytes) {
        return new ByteArrayInputStream(
                ("{}" + " ".repeat(bytes - 2)).getBytes(StandardCharsets.UTF_8));
    }

    /** Never ends, and counts what is read. */
    private static final class Endless extends InputStream {
        private long count;

        @Override
        public int read() {
            count++;
            return ' ';
        }
    }

    @Test
    void acceptsTheLargestBody() throws IOException {
        assertTrue(read(paddedTo(LIMIT)) instanceof SubmitMessageBody);
        assertFails(ErrorCode.PAYLOAD_TOO_LARGE, paddedTo(LIMIT + 1));
    }

    @Test
    void stopsReadingAtTheLimit() {
        Endless body = new Endless();
        assertFails(ErrorCode.PAYLOAD_TOO_LARGE, body);
        assertEquals(LIMIT + 1, body.count);
    }

    @Test
    void readsNothingIfTheAnnouncedSizeIsTooLarge() {
        headers.setContentLength(LIMIT + 1);
        Endless body = new Endless();
        assertFails(ErrorCode.PAYLOAD_TOO_LARGE, body);
        assertEquals(0, body.count);
    }

    @Test
    void rejectsOtherEncodings() {
        assertFails(
                ErrorCode.INVALID_ARGUMENT,
                new ByteArrayInputStream("{\"\u00e9\":1}".getBytes(StandardCharsets.ISO_8859_1)));
    }

    @Test
    void onlyReadsItsOwnType() {
        assertTrue(reader.canRead(SubmitMessageRequest.class, MediaType.APPLICATION_JSON));
        assertEquals(false, reader.canRead(String.class, MediaType.APPLICATION_JSON));
        assertEquals(false, reader.canWrite(SubmitMessageRequest.class, null));
    }
}
