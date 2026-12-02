/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.db;

import de.mieslinger.myknxreader.log.Kv;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTransientException;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Waits for the database at the start (option -dw).
 * <p>
 * After a reboot, the service can start before MariaDB. Without the wait,
 * the service stops 5 times in a short time, and systemd stops to start it.
 * The wait applies only to connection errors. An incorrect password or an
 * unknown database stops the start immediately, because a wait does not
 * correct these errors.
 */
public final class DbWait {

    private static final Logger logger = LoggerFactory.getLogger(DbWait.class);

    /** The time between two tries. */
    public static final Duration INTERVAL = Duration.ofSeconds(5);

    private DbWait() {
    }

    /**
     * Waits until a connection to the database is possible.
     *
     * @param db the connection data
     * @param max the maximum wait time. 0 = one try.
     * @return the wait time
     * @throws SQLException the last error, if no connection is possible in
     * the wait time, or an error that is not a connection error
     * @throws InterruptedException if the thread is interrupted
     */
    public static Duration await(DbConfig db, Duration max) throws SQLException, InterruptedException {
        return await(db, max, INTERVAL);
    }

    /**
     * @param db the connection data
     * @param max the maximum wait time
     * @param interval the time between two tries (tests use a short time)
     * @return the wait time
     * @throws SQLException see {@link #await(DbConfig, Duration)}
     * @throws InterruptedException if the thread is interrupted
     */
    public static Duration await(DbConfig db, Duration max, Duration interval) throws SQLException, InterruptedException {
        long start = System.nanoTime();
        long deadline = start + max.toNanos();
        int attempts = 0;
        while (true) {
            attempts++;
            try (Connection c = db.connect()) {
                Duration waited = Duration.ofNanos(System.nanoTime() - start);
                if (attempts > 1) {
                    logger.info(Kv.msg("The database is available.", "url", db.safeUrl(),
                            "attempts", attempts, "waited_ms", waited.toMillis()));
                }
                return waited;
            } catch (SQLException e) {
                long now = System.nanoTime();
                if (!isConnectionError(e) || now + interval.toNanos() > deadline) {
                    throw e;
                }
                if (attempts == 1) {
                    logger.warn(Kv.msg("The database is not available. The service waits.", "url", db.safeUrl(),
                            "max_wait_s", max.toSeconds(), "error", e.getMessage()));
                }
                Thread.sleep(interval.toMillis());
            }
        }
    }

    /**
     * @return true for errors that can go away without a change of the
     * configuration: the server is not available (SQL state class 08) or a
     * transient error
     */
    static boolean isConnectionError(SQLException e) {
        if (e instanceof SQLTransientException || e instanceof SQLNonTransientConnectionException) {
            // MariaDB Connector/J also gives an incorrect password as a
            // connection exception. The SQL state 28000 shows it.
            return !"28000".equals(e.getSQLState());
        }
        String state = e.getSQLState();
        return state != null && state.startsWith("08");
    }
}
