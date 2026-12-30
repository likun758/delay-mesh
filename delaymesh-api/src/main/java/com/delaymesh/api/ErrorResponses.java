// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.api.generated.model.ErrorResponse;
import com.delaymesh.common.ErrorCode;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

/** Creates the responses of failed requests. */
final class ErrorResponses {
    private ErrorResponses() {}

    static ResponseEntity<ErrorResponse> of(
            HttpServletRequest request, ErrorCode code, String message) {
        return of(request, statusOf(code), code, message);
    }

    /** Creates a response for what the web server or Spring has rejected. */
    static ResponseEntity<ErrorResponse> of(HttpServletRequest request, HttpStatusCode status) {
        if (status.value() == HttpStatus.SERVICE_UNAVAILABLE.value()) {
            return of(
                    request,
                    ErrorCode.NODE_NOT_READY,
                    "the node is starting, stopping or overloaded");
        }
        if (status.value() == HttpStatus.UNAUTHORIZED.value()) {
            return of(request, ErrorCode.UNAUTHORIZED, "a valid token is required");
        }
        if (!status.is4xxClientError()) {
            return of(request, ErrorCode.INTERNAL_ERROR, "an unexpected error");
        }
        HttpStatus known = HttpStatus.resolve(status.value());
        String message = known == null ? "invalid request" : known.getReasonPhrase();
        return of(request, status, ErrorCode.INVALID_ARGUMENT, message);
    }

    private static ResponseEntity<ErrorResponse> of(
            HttpServletRequest request, HttpStatusCode status, ErrorCode code, String message) {
        ResponseEntity.BodyBuilder response =
                ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON);
        if (status.value() == HttpStatus.SERVICE_UNAVAILABLE.value()) {
            response.header("Retry-After", "1");
        }
        if (status.value() == HttpStatus.UNAUTHORIZED.value()) {
            response.header(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
        }
        return response.body(
                new ErrorResponse(code.name(), message, RequestIdFilter.idOf(request)));
    }

    private static HttpStatus statusOf(ErrorCode code) {
        return switch (code) {
            case INVALID_ARGUMENT,
                    INVALID_DELIVER_AT,
                    INVALID_SINK_CONFIG,
                    SINK_TARGET_NOT_ALLOWED,
                    INVALID_CURSOR ->
                    HttpStatus.BAD_REQUEST;
            case UNAUTHORIZED -> HttpStatus.UNAUTHORIZED;
            case MESSAGE_NOT_FOUND -> HttpStatus.NOT_FOUND;
            case MESSAGE_STATE_CONFLICT, NODE_COUNT_MISMATCH -> HttpStatus.CONFLICT;
            case PAYLOAD_TOO_LARGE -> HttpStatus.CONTENT_TOO_LARGE;
            case IDEMPOTENCY_KEY_REUSED -> HttpStatus.UNPROCESSABLE_CONTENT;
            case STORAGE_UNAVAILABLE, LEADER_UNAVAILABLE, NODE_NOT_READY, CAPACITY_EXCEEDED ->
                    HttpStatus.SERVICE_UNAVAILABLE;
            case INTERNAL_ERROR -> HttpStatus.INTERNAL_SERVER_ERROR;
        };
    }
}
