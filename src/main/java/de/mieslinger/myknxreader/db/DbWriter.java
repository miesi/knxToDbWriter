/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.db;

import de.mieslinger.myknxreader.knx.Telegram;
import de.mieslinger.myknxreader.knx.TelegramType;
import de.mieslinger.myknxreader.log.Kv;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes the telegrams into the database. A dedicated thread does the work,
 * Thus a slow or unavailable database does not stop the KNX receiver.
 * <p>
 * If the database is not available, the telegrams stay in the queue (a
 * maximum of {@value #QUEUE_CAPACITY}). The writer tries to connect again
 * each 30 seconds.
 * <p>
 * One time each hour, the writer removes the rows of knx_log that are older
 * than the retention time.
 */
public final class DbWriter implements Runnable, Consumer<Telegram> {

    private static final Logger logger = LoggerFactory.getLogger(DbWriter.class);
    /** The maximum number of telegrams in the queue. */
    public static final int QUEUE_CAPACITY = 100_000;
    private static final Duration RETRY_INTERVAL = Duration.ofSeconds(30);
    private static final Duration CLEANUP_INTERVAL = Duration.ofHours(1);
    /** The cleanup deletes the rows in parts, so that each part is short. */
    private static final int CLEANUP_BATCH = 10_000;
    private static final int MAX_VALUE_LENGTH = 40;
    private static final int MAX_DESC_LENGTH = 400;
    private static final int MAX_ASDU_LENGTH = 64;

    private static final String INSERT_LOG
            = "insert into knx_log (ts, src_addr, dst_addr, dst_desc, dpt, value, ev_type, asdu) values (?,?,?,?,?,?,?,?)";

    private final DbConfig db;
    private final int retentionMonths;
    private final BlockingQueue<Telegram> queue = new LinkedBlockingQueue<>(QUEUE_CAPACITY);
    private final Set<String> knownDataTables = ConcurrentHashMap.newKeySet();
    private final AtomicLong written = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong dropped = new AtomicLong();
    private final Object idle = new Object();
    private long idleCount;
    private int failedConnects;
    private volatile boolean running = true;
    private volatile boolean connected;
    private volatile Instant nextCleanup = Instant.now().plusSeconds(60);
    private Connection conn;
    private Thread thread;

    /**
     * @param db the connection data
     * @param retentionMonths the retention time of knx_log in months
     */
    public DbWriter(DbConfig db, int retentionMonths) {
        this.db = db;
        this.retentionMonths = retentionMonths;
    }

    /**
     * Starts the writer thread.
     */
    public synchronized void start() {
        thread = new Thread(this, "db-writer");
        thread.setDaemon(true);
        thread.start();
    }

    /**
     * Stops the writer thread. Telegrams in the queue are not written.
     */
    public void stop() {
        running = false;
        Thread t = thread;
        if (t != null) {
            t.interrupt();
            try {
                t.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        closeQuietly();
    }

    @Override
    public void accept(Telegram t) {
        if (!queue.offer(t)) {
            long n = dropped.incrementAndGet();
            if (n == 1 || n % 1000 == 0) {
                logger.warn(Kv.msg("The database queue is full. The service does not write some telegrams.",
                        "dropped", n, "capacity", QUEUE_CAPACITY));
            }
        }
    }

    @Override
    public void run() {
        while (running) {
            try {
                Telegram t = queue.poll(1, TimeUnit.SECONDS);
                if (Instant.now().isAfter(nextCleanup)) {
                    cleanup();
                }
                if (t != null) {
                    writeWithRetry(t);
                } else {
                    synchronized (idle) {
                        idleCount++;
                        idle.notifyAll();
                    }
                }
            } catch (InterruptedException e) {
                if (!running) {
                    return;
                }
            } catch (RuntimeException e) {
                logger.warn(Kv.msg("The database writer has an unexpected error."), e);
            }
        }
    }

    private void writeWithRetry(Telegram t) throws InterruptedException {
        for (int attempt = 1; attempt <= 2 && running; attempt++) {
            ensureConnection();
            try {
                write(t);
                written.incrementAndGet();
                return;
            } catch (SQLException e) {
                logger.warn(Kv.msg("The service cannot write a telegram into the database.",
                        "attempt", attempt, "dst", t.destination(), "error", e.getMessage()));
                closeQuietly();
            }
        }
        failed.incrementAndGet();
    }

    private void write(Telegram t) throws SQLException {
        Timestamp ts = Timestamp.from(t.timestamp());
        try (PreparedStatement ps = conn.prepareStatement(INSERT_LOG)) {
            ps.setTimestamp(1, ts);
            ps.setString(2, t.source().toString());
            ps.setString(3, t.destination().toString());
            ps.setString(4, t.entry() == null ? null : cut(t.entry().combinedName(), MAX_DESC_LENGTH));
            ps.setString(5, t.entry() != null && t.entry().hasDpt() ? t.entry().dptId() : "");
            ps.setString(6, t.hasValue() ? cut(t.value().formatted(), MAX_VALUE_LENGTH) : "");
            ps.setString(7, t.type().dbName());
            ps.setString(8, t.hasValue() ? cut(t.value().asdu(), MAX_ASDU_LENGTH) : null);
            ps.executeUpdate();
        }
        writeData(t, ts);
    }

    /**
     * Writes a numeric value into the data table of the group address.
     */
    private void writeData(Telegram t, Timestamp ts) throws SQLException {
        if (t.type() == TelegramType.READ || t.entry() == null || !t.entry().hasDpt()
                || !(t.value().value() instanceof Number n)) {
            return;
        }
        Schema.DataKind kind = Schema.dataKind(t.entry().mainNumber());
        if (kind == Schema.DataKind.NONE) {
            return;
        }
        String table = Schema.dataTableName(t.destination(), t.entry().dptId());
        if (!knownDataTables.contains(table)) {
            Schema.ensureDataTable(db, table, kind);
            knownDataTables.add(table);
        }
        try (PreparedStatement ps = conn.prepareStatement("insert into " + table + " (ts, value) values (?,?)")) {
            ps.setTimestamp(1, ts);
            if (kind == Schema.DataKind.DOUBLE) {
                ps.setDouble(2, n.doubleValue());
            } else {
                ps.setLong(2, Math.round(n.doubleValue()));
            }
            ps.executeUpdate();
        } catch (SQLIntegrityConstraintViolationException e) {
            // Two telegrams in the same microsecond. The primary key is ts.
            logger.debug(Kv.msg("The data table has a row with the same time.", "table", table));
        }
    }

    /**
     * Removes the rows of knx_log that are older than the retention time.
     */
    private void cleanup() throws InterruptedException {
        nextCleanup = Instant.now().plus(CLEANUP_INTERVAL);
        ensureConnection();
        if (!running) {
            return;
        }
        long total = 0;
        try (PreparedStatement ps = conn.prepareStatement(
                "delete from knx_log where ts < (now() - interval ? month) limit " + CLEANUP_BATCH)) {
            ps.setInt(1, retentionMonths);
            int n;
            do {
                n = ps.executeUpdate();
                total += n;
            } while (n == CLEANUP_BATCH && running);
            logger.info(Kv.msg("The service deleted old rows.", "table", Schema.LOG_TABLE,
                    "rows", total, "retention_months", retentionMonths));
        } catch (SQLException e) {
            logger.warn(Kv.msg("The service cannot delete old rows.", "table", Schema.LOG_TABLE,
                    "error", e.getMessage()));
            closeQuietly();
        }
    }

    /**
     * Opens the connection if necessary. Waits until the connection is
     * available or the writer stops.
     */
    private void ensureConnection() throws InterruptedException {
        while (running) {
            try {
                if (conn != null && conn.isValid(5)) {
                    return;
                }
            } catch (SQLException e) {
                // continue with a new connection
            }
            closeQuietly();
            try {
                conn = db.connect();
                if (!connected) {
                    logger.info(Kv.msg("The database writer is connected.", "url", db.safeUrl(),
                            "failed_attempts", failedConnects));
                }
                connected = true;
                failedConnects = 0;
                return;
            } catch (SQLException e) {
                connected = false;
                // Write the first failure and then one message each 10 minutes.
                if (failedConnects++ % 20 == 0) {
                    logger.warn(Kv.msg("The database is not available. The service tries again each 30 seconds.",
                            "url", db.safeUrl(), "attempt", failedConnects, "queue", queue.size(),
                            "error", e.getMessage(), "hint", DbConfig.hint(e)));
                }
                Thread.sleep(RETRY_INTERVAL.toMillis());
            }
        }
    }

    private void closeQuietly() {
        if (conn != null) {
            try {
                conn.close();
            } catch (SQLException e) {
                // the connection is already broken
            }
            conn = null;
        }
    }

    private static String cut(String s, int max) {
        return s == null || s.length() <= max ? s : s.substring(0, max);
    }

    /**
     * Waits until the queue is empty and the writer has written the last
     * telegram. The tests use this method.
     *
     * @param timeout the maximum time to wait
     * @return true if the writer is idle
     * @throws InterruptedException if the thread is interrupted
     */
    public boolean awaitIdle(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        synchronized (idle) {
            long before = idleCount;
            while (System.nanoTime() < deadline) {
                // An idle period starts after the writer wrote the last
                // telegram from the queue.
                if (idleCount > before && queue.isEmpty()) {
                    return true;
                }
                idle.wait(Math.max(1, (deadline - System.nanoTime()) / 1_000_000));
            }
        }
        return false;
    }

    /**
     * Starts the cleanup in the next loop of the writer. The tests use this method.
     */
    public void cleanupNow() {
        nextCleanup = Instant.EPOCH;
    }

    /**
     * @return the number of telegrams in the queue
     */
    public int queueSize() {
        return queue.size();
    }

    /**
     * @return the number of written telegrams
     */
    public long written() {
        return written.get();
    }

    /**
     * @return the number of telegrams that the writer could not write
     */
    public long failed() {
        return failed.get();
    }

    /**
     * @return the number of telegrams that did not go into the full queue
     */
    public long dropped() {
        return dropped.get();
    }

    /**
     * @return true if the last connection attempt was successful
     */
    public boolean isConnected() {
        return connected;
    }
}
