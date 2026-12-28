// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.sinks;

import static java.nio.charset.StandardCharsets.ISO_8859_1;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/** An HTTP server that can also break the rules of HTTP. */
final class Receiver implements AutoCloseable {
    /** Answers one request, or closes the connection by throwing. */
    interface Reply {
        void write(OutputStream out) throws Exception;
    }

    /** A complete request as it was sent. */
    record Request(String line, Map<String, List<String>> headers, byte[] body) {
        /** The only value of a header, or null. */
        String header(String name) {
            List<String> values = headers.get(name);
            if (values == null) {
                return null;
            }
            if (values.size() != 1) {
                throw new AssertionError(name + " was sent " + values.size() + " times");
            }
            return values.getFirst();
        }
    }

    final List<Request> requests = new CopyOnWriteArrayList<>();
    final AtomicInteger connections = new AtomicInteger();
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private final ServerSocket server;
    private volatile Reply reply;

    Receiver(Reply reply) {
        this.reply = reply;
        try {
            server = new ServerSocket(0, 200, InetAddress.getByName("127.0.0.1"));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        Thread.ofVirtual().start(this::accept);
    }

    static Reply status(int code, String... headers) {
        StringBuilder text = new StringBuilder("HTTP/1.1 " + code + " Status\r\n");
        for (String header : headers) {
            text.append(header).append("\r\n");
        }
        text.append("Content-Length: 0\r\n\r\n");
        return out -> out.write(text.toString().getBytes(ISO_8859_1));
    }

    void answer(Reply next) {
        reply = next;
    }

    int port() {
        return server.getLocalPort();
    }

    String url() {
        return "http://127.0.0.1:" + port() + "/";
    }

    private void accept() {
        while (!server.isClosed()) {
            try {
                Socket socket = server.accept();
                sockets.add(socket);
                connections.incrementAndGet();
                Thread.ofVirtual().start(() -> serve(socket));
            } catch (IOException e) {
                return;
            }
        }
    }

    private void serve(Socket socket) {
        try (socket) {
            InputStream in = socket.getInputStream();
            String line;
            while ((line = readLine(in)) != null) {
                Map<String, List<String>> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
                String header;
                while ((header = readLine(in)) != null && !header.isEmpty()) {
                    int colon = header.indexOf(':');
                    headers.computeIfAbsent(
                                    header.substring(0, colon),
                                    name -> new CopyOnWriteArrayList<>())
                            .add(header.substring(colon + 1).strip());
                }
                int length =
                        Integer.parseInt(
                                headers.getOrDefault("Content-Length", List.of("0")).getFirst());
                byte[] body = in.readNBytes(length);
                if (body.length < length) {
                    return;
                }
                requests.add(new Request(line, headers, body));
                reply.write(socket.getOutputStream());
                socket.getOutputStream().flush();
            }
        } catch (Exception e) {
            // The client or a reply has closed the connection, which is what some tests want.
        }
    }

    private static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        int next;
        while ((next = in.read()) != -1) {
            if (next == '\n') {
                return line.toString(ISO_8859_1).stripTrailing();
            }
            line.write(next);
        }
        return null;
    }

    @Override
    public void close() throws IOException {
        server.close();
        for (Socket socket : sockets) {
            socket.close();
        }
    }
}
