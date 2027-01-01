/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.nio.charset.StandardCharsets.US_ASCII;

/**
 * Stands between the proxy and LocalStack in a rehearsal and holds back the answer to each HTTP request, to imitate a
 * slow store. It is never part of a run against AWS.
 */
public final class StoreDelayRelay implements Closeable {

    private static final int PORT = 4566;
    private static final int BUFFER_BYTES = 64 * 1024;
    private static final String INTERIM_ANSWER = "HTTP/1.1 100";

    private final ServerSocket listener;
    private final InetSocketAddress store;
    private final Duration delay;
    private final Pause pause;

    /** How the relay waits, so that a test can observe the waits instead of timing them. */
    interface Pause {

        void take(Duration duration) throws InterruptedException;
    }

    StoreDelayRelay(int port, InetSocketAddress store, Duration delay, Pause pause) throws IOException {
        this.listener = new ServerSocket(port);
        this.store = store;
        this.delay = delay;
        this.pause = pause;
    }

    public static void main(String[] arguments) throws IOException {
        var delay = Duration.ofMillis(Long.parseLong(System.getenv("S3_DELAY_MILLIS")));
        var store = InetSocketAddress.createUnresolved("localstack", PORT);
        try (var relay = new StoreDelayRelay(PORT, store, delay, Thread::sleep)) {
            System.out.println("holding back each answer of " + store + " by " + delay.toMillis() + " ms");
            relay.serve();
        }
    }

    int port() {
        return listener.getLocalPort();
    }

    void serve() {
        while (!listener.isClosed()) {
            try {
                var client = listener.accept();
                Thread.ofVirtual().start(() -> relay(client));
            }
            catch (IOException e) {
                if (!listener.isClosed()) {
                    System.err.println("could not accept a connection: " + e.getMessage());
                }
            }
        }
    }

    @Override
    public void close() throws IOException {
        listener.close();
    }

    private void relay(Socket client) {
        try (client; var server = new Socket(store.getHostString(), store.getPort())) {
            client.setTcpNoDelay(true);
            server.setTcpNoDelay(true);
            var answerOwed = new AtomicBoolean();
            Thread.ofVirtual().start(() -> forwardRequests(client, server, answerOwed));
            forwardAnswers(server, client, answerOwed);
        }
        catch (IOException e) {
            System.err.println("could not relay a connection: " + e.getMessage());
        }
    }

    private void forwardRequests(Socket client, Socket server, AtomicBoolean answerOwed) {
        var buffer = new byte[BUFFER_BYTES];
        try (client; server) {
            var requests = client.getInputStream();
            for (int length = requests.read(buffer); length >= 0; length = requests.read(buffer)) {
                answerOwed.set(true);
                server.getOutputStream().write(buffer, 0, length);
            }
        }
        catch (IOException connectionEnded) {
            return;
        }
    }

    private void forwardAnswers(Socket server, Socket client, AtomicBoolean answerOwed) {
        var buffer = new byte[BUFFER_BYTES];
        try {
            var answers = server.getInputStream();
            for (int length = answers.read(buffer); length >= 0; length = answers.read(buffer)) {
                if (!isInterim(buffer, length) && answerOwed.compareAndSet(true, false)) {
                    pause.take(delay);
                }
                client.getOutputStream().write(buffer, 0, length);
            }
        }
        catch (IOException connectionEnded) {
            return;
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean isInterim(byte[] answer, int length) {
        return new String(answer, 0, Math.min(length, INTERIM_ANSWER.length()), US_ASCII).equals(INTERIM_ANSWER);
    }
}
