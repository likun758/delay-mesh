// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import com.delaymesh.spi.DeliveryResult;
import java.io.IOException;
import java.io.InterruptedIOException;
import okhttp3.Call;
import okhttp3.Connection;
import okhttp3.EventListener;
import okhttp3.Response;

/**
 * Records how far one call has got, which decides its result.
 *
 * <p>OkHttp throws exceptions for some complete responses, such as 407 or 204 with a body. The
 * status is therefore taken from here, otherwise a message would be sent again that has arrived.
 * All methods are called by the thread of the call.
 */
final class CallProgress extends EventListener {
    private boolean isHandshakeStarted;
    private boolean isConnected;

    /** Null until the headers of the response are complete. */
    private Integer status;

    @Override
    public void secureConnectStart(Call call) {
        isHandshakeStarted = true;
    }

    @Override
    public void connectionAcquired(Call call, Connection connection) {
        isConnected = true;
    }

    @Override
    public void responseHeadersEnd(Call call, Response response) {
        // OkHttp accepts any three digits, but a status below 100 is not HTTP.
        if (response.code() >= 100) {
            status = response.code();
        }
    }

    boolean hasStatus() {
        return status != null;
    }

    /** Returns the result of a call with a status, whatever has happened afterwards. */
    DeliveryResult result() {
        return HttpResults.ofStatus(status);
    }

    /** Returns the result of a call that has ended without a status. */
    DeliveryResult resultOf(IOException failure) {
        for (Throwable e = failure; e != null; e = e.getCause()) {
            if (e instanceof NameResolver.LookupFailedException lookup) {
                return lookup.result();
            }
        }
        if (failure instanceof InterruptedIOException) {
            return HttpResults.TIMEOUT;
        }
        if (isConnected) {
            return HttpResults.IO_ERROR;
        }
        return isHandshakeStarted ? HttpResults.TLS_FAILED : HttpResults.CONNECT_FAILED;
    }
}
