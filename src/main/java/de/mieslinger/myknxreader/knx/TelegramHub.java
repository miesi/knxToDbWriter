/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.knx;

import de.mieslinger.myknxreader.log.Kv;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Gives each telegram to all subscribers: the value cache, the database
 * writer and the live connections of the web pages (SSE).
 * <p>
 * A subscriber must not block. A subscriber that must do slow work (for
 * example the database writer) puts the telegram into its own queue.
 */
public final class TelegramHub implements Consumer<Telegram> {

    private static final Logger logger = LoggerFactory.getLogger(TelegramHub.class);

    private final List<Consumer<Telegram>> subscribers = new CopyOnWriteArrayList<>();
    private final AtomicLong received = new AtomicLong();
    private final AtomicLong unknownAddress = new AtomicLong();
    private final AtomicLong sent = new AtomicLong();

    /**
     * @param s the subscriber
     */
    public void subscribe(Consumer<Telegram> s) {
        subscribers.add(s);
    }

    /**
     * @param s the subscriber
     */
    public void unsubscribe(Consumer<Telegram> s) {
        subscribers.remove(s);
    }

    @Override
    public void accept(Telegram t) {
        if (t.local()) {
            sent.incrementAndGet();
        } else {
            received.incrementAndGet();
        }
        if (t.entry() == null) {
            unknownAddress.incrementAndGet();
        }
        if (logger.isDebugEnabled()) {
            logger.debug(Kv.msg("Telegram.",
                    "type", t.type().dbName(), "src", t.source(), "dst", t.destination(),
                    "dpt", t.value() == null ? null : t.value().dpt(),
                    "value", t.value() == null ? null : t.value().formatted(),
                    "asdu", t.value() == null ? null : t.value().asdu(),
                    "local", t.local()));
        }
        for (Consumer<Telegram> s : subscribers) {
            try {
                s.accept(t);
            } catch (RuntimeException e) {
                logger.warn(Kv.msg("A telegram subscriber failed.", "subscriber", s.getClass().getSimpleName()), e);
            }
        }
    }

    /**
     * @return the number of telegrams from the bus
     */
    public long received() {
        return received.get();
    }

    /**
     * @return the number of telegrams that this service sent
     */
    public long sent() {
        return sent.get();
    }

    /**
     * @return the number of telegrams to addresses that are not in the ETS
     * export
     */
    public long unknownAddress() {
        return unknownAddress.get();
    }

    /**
     * @return the number of subscribers
     */
    public int subscriberCount() {
        return subscribers.size();
    }
}
