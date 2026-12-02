/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.db;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import de.mieslinger.myknxreader.TestDb;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.sql.SQLException;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/**
 * The wait for the database at the start (option -dw), with the real
 * MariaDB.
 */
class DbWaitIT {

    private static final Duration STEP = Duration.ofMillis(200);

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            return s.getLocalPort();
        }
    }

    private static DbConfig withPort(int port) {
        DbConfig c = TestDb.config();
        String url = c.url().replaceFirst("//[^/]+/", "//127.0.0.1:" + port + "/");
        return new DbConfig(c.driverClass(), url, c.user(), c.password());
    }

    private static long msSince(long start) {
        return (System.nanoTime() - start) / 1_000_000;
    }

    @Test
    void availableDatabaseGivesNoWait() throws Exception {
        Duration waited = DbWait.await(TestDb.config(), Duration.ofSeconds(5), STEP);
        assertTrue(waited.compareTo(Duration.ofSeconds(1)) < 0, waited.toString());
    }

    @Test
    void noServerOnThePortStopsAfterTheWaitTime() throws Exception {
        DbConfig db = withPort(freePort());
        long start = System.nanoTime();
        assertThrows(SQLException.class, () -> DbWait.await(db, Duration.ofMillis(1500), STEP));
        long ms = msSince(start);
        assertTrue(ms >= 1400 && ms < 5000, "duration " + ms);
    }

    @Test
    void zeroWaitTriesOneTime() throws Exception {
        DbConfig db = withPort(freePort());
        long start = System.nanoTime();
        assertThrows(SQLException.class, () -> DbWait.await(db, Duration.ZERO, STEP));
        assertTrue(msSince(start) < 1000);
    }

    @Test
    void incorrectPasswordStopsImmediately() {
        DbConfig c = TestDb.config();
        DbConfig db = new DbConfig(c.driverClass(), c.url(), c.user(), c.password() + "-wrong");
        long start = System.nanoTime();
        SQLException e = assertThrows(SQLException.class, () -> DbWait.await(db, Duration.ofSeconds(10), STEP));
        assertTrue(msSince(start) < 3000, "no wait for an incorrect password");
        assertEquals("28000", e.getSQLState());
    }

    @Test
    void databaseThatStartsLaterIsUsed() throws Exception {
        int port = freePort();
        URI real = URI.create(TestDb.url().substring("jdbc:".length()));
        // A TCP forwarder to the real server starts after 1 second. Before
        // this, the port refuses connections.
        Thread forwarder = Thread.ofVirtual().start(() -> forward(port, real.getHost(), real.getPort()));
        try {
            Duration waited = DbWait.await(withPort(port), Duration.ofSeconds(10), STEP);
            assertTrue(waited.compareTo(Duration.ofMillis(800)) > 0, waited.toString());
        } finally {
            forwarder.interrupt();
        }
    }

    private static void forward(int port, String host, int targetPort) {
        try {
            Thread.sleep(1000);
            try (ServerSocket server = new ServerSocket(port, 50, InetAddress.getLoopbackAddress())) {
                server.setSoTimeout(200);
                while (!Thread.currentThread().isInterrupted()) {
                    Socket client;
                    try {
                        client = server.accept();
                    } catch (SocketTimeoutException e) {
                        continue;
                    }
                    Socket target = new Socket(host, targetPort);
                    Thread.ofVirtual().start(() -> pipe(client, target));
                    Thread.ofVirtual().start(() -> pipe(target, client));
                }
            }
        } catch (IOException | InterruptedException e) {
            // end of the test
        }
    }

    private static void pipe(Socket from, Socket to) {
        try (InputStream in = from.getInputStream(); OutputStream out = to.getOutputStream()) {
            in.transferTo(out);
        } catch (IOException e) {
            // connection closed
        } finally {
            try {
                from.close();
                to.close();
            } catch (IOException e) {
                // ignore
            }
        }
    }
}
