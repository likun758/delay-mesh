// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import static java.nio.charset.StandardCharsets.ISO_8859_1;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;

/** An HTTP server that answers with any bytes, also with those that are not HTTP. */
final class TestReceiver implements AutoCloseable {
    /** Writes the response, or closes the connection by throwing. */
    interface Reply {
        void write(OutputStream out) throws Exception;
    }

    record Request(String line, List<String> headers, byte[] body) {
        /** Returns all values of a header. */
        List<String> values(String name) {
            String prefix = name.toLowerCase(Locale.ROOT) + ":";
            return headers.stream()
                    .filter(header -> header.toLowerCase(Locale.ROOT).startsWith(prefix))
                    .map(header -> header.substring(prefix.length()).strip())
                    .toList();
        }
    }

    final List<Request> requests = new CopyOnWriteArrayList<>();
    final AtomicInteger connections = new AtomicInteger();

    /** Has a permit for each connection that has ended. */
    final Semaphore ended = new Semaphore(0);

    volatile Reply reply = text("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private final ServerSocket server;

    TestReceiver() throws IOException {
        server = listen();
        Thread.ofPlatform().daemon().start(this::accept);
    }

    /**
     * Listens on the loopback address, at a port that nobody uses on all addresses either: other
     * programs on this computer may do so.
     */
    static ServerSocket listen() throws IOException {
        while (true) {
            ServerSocket socket = new ServerSocket(0, 200, InetAddress.getByName("127.0.0.1"));
            int port = socket.getLocalPort();
            socket.close();
            try (ServerSocket all = new ServerSocket(port)) {
                port = all.getLocalPort();
            } catch (IOException e) {
                // Used on another address: try the next one.
                continue;
            }
            return new ServerSocket(port, 200, InetAddress.getByName("127.0.0.1"));
        }
    }

    static Reply text(String response) {
        return out -> out.write(response.getBytes(ISO_8859_1));
    }

    int port() {
        return server.getLocalPort();
    }

    String url() {
        return "http://127.0.0.1:" + port() + "/";
    }

    private void accept() {
        while (true) {
            try {
                Socket socket = server.accept();
                sockets.add(socket);
                connections.incrementAndGet();
                Thread.ofPlatform().daemon().start(() -> serve(socket));
            } catch (IOException e) {
                // The test has ended.
                return;
            }
        }
    }

    private void serve(Socket socket) {
        try (socket) {
            InputStream in = socket.getInputStream();
            for (String line = readLine(in); !line.isEmpty(); line = readLine(in)) {
                List<String> headers = new ArrayList<>();
                for (String header = readLine(in); !header.isEmpty(); header = readLine(in)) {
                    headers.add(header);
                }
                Request request = new Request(line, headers, new byte[0]);
                int length = Integer.parseInt(request.values("Content-Length").getFirst());
                requests.add(new Request(line, headers, in.readNBytes(length)));
                reply.write(socket.getOutputStream());
                socket.getOutputStream().flush();
            }
        } catch (Exception e) {
            // The client or the reply has closed the connection.
        } finally {
            ended.release();
        }
    }

    /** Returns an empty text at the end. */
    private static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        for (int next = in.read(); next != -1 && next != '\n'; next = in.read()) {
            line.write(next);
        }
        return line.toString(ISO_8859_1).stripTrailing();
    }

    @Override
    public void close() throws IOException {
        server.close();
        for (Socket socket : sockets) {
            socket.close();
        }
    }
}
