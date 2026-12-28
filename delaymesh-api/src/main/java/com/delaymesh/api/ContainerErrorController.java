// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.api.generated.model.ErrorResponse;
import jakarta.servlet.DispatcherType;
import jakarta.servlet.RequestDispatcher;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.boot.webmvc.error.ErrorController;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Gives the errors that the web server reports the same format as all others. */
@RestController
final class ContainerErrorController implements ErrorController {
    private static final int NOT_FOUND = 404;

    @RequestMapping("/error")
    ResponseEntity<ErrorResponse> error(HttpServletRequest request) {
        Object status = request.getAttribute(RequestDispatcher.ERROR_STATUS_CODE);
        // For callers from outside, this path does not exist.
        boolean isError = request.getDispatcherType() == DispatcherType.ERROR;
        int code = isError && status instanceof Integer value ? value : NOT_FOUND;
        return ErrorResponses.of(request, HttpStatusCode.valueOf(code));
    }
}
