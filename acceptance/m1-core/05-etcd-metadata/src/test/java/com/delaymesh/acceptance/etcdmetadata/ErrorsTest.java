// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.etcdmetadata;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.EtcdException;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.EtcdTimeoutException;
import com.delaymesh.cluster.etcd.EtcdUnavailableException;
import com.delaymesh.cluster.etcd.Write;
import io.etcd.jetcd.api.KVGrpc;
import io.etcd.jetcd.api.TxnRequest;
import io.etcd.jetcd.api.TxnResponse;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Check 3: what ETCD itself says about a write whose result it does not know. */
class ErrorsTest {
    /** With all addresses, the port may belong to another program on this one. */
    private static final InetSocketAddress LOOPBACK =
            new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);

    @ParameterizedTest
    @CsvSource({
        "UNAVAILABLE, etcdserver: request timed out, false",
        "UNAVAILABLE, etcdserver: leader changed, false",
        "UNAVAILABLE, 'etcdserver: request timed out, possibly due to connection lost', false",
        "UNKNOWN, something else, false",
        "RESOURCE_EXHAUSTED, etcdserver: mvcc: database space exceeded, false",
        "PERMISSION_DENIED, etcdserver: permission denied, true",
        "NOT_FOUND, etcdserver: requested lease not found, true"
    })
    void distinguishesRejectedFromUnknown(Status.Code code, String description, boolean rejected)
            throws IOException {
        AtomicInteger calls = new AtomicInteger();
        KVGrpc.KVImplBase service =
                new KVGrpc.KVImplBase() {
                    @Override
                    public void txn(TxnRequest request, StreamObserver<TxnResponse> response) {
                        calls.incrementAndGet();
                        response.onError(
                                code.toStatus().withDescription(description).asException());
                    }
                };
        Server server = NettyServerBuilder.forAddress(LOOPBACK).addService(service).build().start();
        try (EtcdStore store = EtcdServer.open("test", server.getPort())) {
            EtcdException e =
                    assertThrows(
                            EtcdException.class,
                            () ->
                                    store.commit(
                                            List.of(new Condition.Absent("x/a")),
                                            List.of(new Write.Put("x/a", "1", 0))));
            assertEquals(
                    rejected ? EtcdUnavailableException.class : EtcdTimeoutException.class,
                    e.getClass());
            assertEquals(1, calls.get(), "calls");
        } finally {
            server.shutdownNow();
        }
    }
}
