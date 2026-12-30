// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.api.generated.model.ErrorResponse;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

/** Converts all exceptions to error responses. */
@RestControllerAdvice
final class ApiExceptionHandler {
    private static final Logger LOG = LoggerFactory.getLogger(ApiExceptionHandler.class);

    @ExceptionHandler
    ResponseEntity<ErrorResponse> handle(DelayMeshException e, HttpServletRequest request) {
        return ErrorResponses.of(request, e.code(), e.getMessage());
    }

    /** The body is incomplete, or the connection has been lost. */
    @ExceptionHandler
    ResponseEntity<ErrorResponse> handle(IOException e, HttpServletRequest request) {
        LOG.debug("The request {} could not be read", RequestIdFilter.idOf(request), e);
        return ErrorResponses.of(request, ErrorCode.INVALID_ARGUMENT, "the body could not be read");
    }

    /** The body is empty. Everything else is found out by {@link BodyReader}. */
    @ExceptionHandler
    ResponseEntity<ErrorResponse> handle(
            HttpMessageNotReadableException e, HttpServletRequest request) {
        return ErrorResponses.of(request, ErrorCode.INVALID_ARGUMENT, "the body is missing");
    }

    /** A parameter has the wrong type. The name is the one in the contract. */
    @ExceptionHandler
    ResponseEntity<ErrorResponse> handle(
            MethodArgumentTypeMismatchException e, HttpServletRequest request) {
        return ErrorResponses.of(
                request, ErrorCode.INVALID_ARGUMENT, e.getName() + " has an invalid value");
    }

    /** Tells which methods are allowed, as HTTP requires it. */
    @ExceptionHandler
    ResponseEntity<ErrorResponse> handle(
            HttpRequestMethodNotSupportedException e, HttpServletRequest request) {
        ResponseEntity<ErrorResponse> response = ErrorResponses.of(request, e.getStatusCode());
        HttpHeaders headers = new HttpHeaders();
        headers.putAll(e.getHeaders());
        headers.putAll(response.getHeaders());
        return new ResponseEntity<>(response.getBody(), headers, response.getStatusCode());
    }

    @ExceptionHandler
    ResponseEntity<ErrorResponse> handle(Exception e, HttpServletRequest request) {
        if (e instanceof org.springframework.web.ErrorResponse rejected) {
            return ErrorResponses.of(request, rejected.getStatusCode());
        }
        // Spring wraps errors such as a StackOverflowError.
        Throwable failure =
                e instanceof ServletException && e.getCause() != null ? e.getCause() : e;
        // Without its message, which could contain a part of the request.
        Throwable withoutMessage = new IllegalStateException(failure.getClass().getName());
        withoutMessage.setStackTrace(failure.getStackTrace());
        LOG.error("The request {} has failed", RequestIdFilter.idOf(request), withoutMessage);
        return ErrorResponses.of(request, ErrorCode.INTERNAL_ERROR, "an unexpected error");
    }
}
