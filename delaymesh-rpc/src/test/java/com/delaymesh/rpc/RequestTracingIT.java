// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.NodeEndpoint;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Context;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Without an SDK, a span has the context of its parent, so that this shows what has arrived. */
class RequestTracingIT {
    private static final String TRACE_ID = "0af7651916cd43dd8448eb211c80319c";

    private final List<SpanContext> found = new CopyOnWriteArrayList<>();
    private RpcServer server;
    private LeaderClients clients;

    @BeforeEach
    void start() throws IOException {
        TestLeader leader = new TestLeader();
        leader.behavior =
                result -> {
                    found.add(Span.current().getSpanContext());
                    return result;
                };
        server = RpcServer.create(Ports.free(), leader);
        server.start();
        clients = LeaderClients.create();
    }

    @AfterEach
    void stop() {
        clients.close();
        server.close();
    }

    private void create(int number) {
        clients.forNode(new NodeEndpoint("node-1", "127.0.0.1", server.port()))
                .create(TestLeader.command(number));
    }

    @Test
    void theLeaderContinuesTheTraceOfTheCallerWithoutItsState() {
        SpanContext caller =
                SpanContext.create(
                        TRACE_ID,
                        "b7ad6b7169203331",
                        TraceFlags.getSampled(),
                        TraceState.builder().put("vendor", "secret").build());
        Context.root().with(Span.wrap(caller)).wrap(() -> create(1)).run();
        create(2);

        SpanContext first = found.getFirst();
        assertEquals(TRACE_ID, first.getTraceId());
        assertEquals(caller.getSpanId(), first.getSpanId());
        assertTrue(first.isSampled());
        assertTrue(first.isRemote());
        assertTrue(first.getTraceState().isEmpty());
        // Threads are reused, but not what belongs to a request.
        assertFalse(found.getLast().isValid());
        assertFalse(Span.current().getSpanContext().isValid());
    }
}
