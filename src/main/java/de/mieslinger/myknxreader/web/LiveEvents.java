/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.web;

import de.mieslinger.myknxreader.knx.Telegram;
import java.time.Duration;
import java.time.ZoneId;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Sends each telegram with a value to all open live connections (Server-Sent
 * Events, GET /api/events). Each connection has its own queue. A connection
 * that does not read fast enough gets an empty queue and closes. The browser then
 * connects again (EventSource does this automatically).
 */
public final class LiveEvents implements Consumer<Telegram> {

    /** The maximum number of events in the queue of one connection. */
    private static final int CLIENT_QUEUE = 1000;
    /** This text in a queue tells the connection to close. */
    private static final String CLOSE = "\u0000close";

    private final Set<Client> clients = ConcurrentHashMap.newKeySet();
    private final ZoneId zone;

    /**
     * @param zone the time zone of the timestamps in the events
     */
    public LiveEvents(ZoneId zone) {
        this.zone = zone;
    }

    @Override
    public void accept(Telegram t) {
        if (!t.hasValue() || clients.isEmpty()) {
            return;
        }
        String json = Json.write(Json.groupAddress(t.destination(), t.entry(), t, zone));
        for (Client c : clients) {
            c.offer(json);
        }
    }

    /**
     * Opens a live connection.
     *
     * @return the connection. Close it when the HTTP request ends.
     */
    public Client open() {
        Client c = new Client();
        clients.add(c);
        return c;
    }

    /**
     * Closes all live connections. The service calls this method when it
     * stops.
     */
    public void closeAll() {
        for (Client c : clients) {
            c.queue.clear();
            c.queue.offer(CLOSE);
        }
    }

    /**
     * @return the number of open live connections
     */
    public int count() {
        return clients.size();
    }

    /**
     * One live connection.
     */
    public final class Client implements AutoCloseable {

        private final BlockingQueue<String> queue = new ArrayBlockingQueue<>(CLIENT_QUEUE);
        private volatile boolean closed;

        private void offer(String json) {
            if (!queue.offer(json)) {
                closed = true;
                queue.clear();
                queue.offer(CLOSE);
            }
        }

        /**
         * Waits for the next event.
         *
         * @param timeout the maximum time to wait
         * @return the JSON of the event, or null after the timeout
         * @throws InterruptedException if the thread is interrupted
         */
        public String poll(Duration timeout) throws InterruptedException {
            String s = queue.poll(timeout.toMillis(), TimeUnit.MILLISECONDS);
            if (CLOSE.equals(s)) {
                closed = true;
                return null;
            }
            return s;
        }

        /**
         * @return true if the connection must close
         */
        public boolean isClosed() {
            return closed;
        }

        @Override
        public void close() {
            closed = true;
            clients.remove(this);
        }
    }
}
