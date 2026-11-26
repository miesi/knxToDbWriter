/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.knx;

import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import tuwien.auto.calimero.GroupAddress;

/**
 * Keeps the last value of each group address in memory. The REST API and the
 * web pages read the values from here.
 * <p>
 * Only telegrams with a value (write and response) change the cache. At the
 * start, the service fills the cache from the table knx_log.
 */
public final class ValueCache implements Consumer<Telegram> {

    private final Map<GroupAddress, Telegram> last = new ConcurrentHashMap<>();

    @Override
    public void accept(Telegram t) {
        if (!t.hasValue()) {
            return;
        }
        // Do not replace a newer value with an older value (start-up from the
        // database at the same time as telegrams from the bus).
        last.merge(t.destination(), t, (old, neu) -> neu.timestamp().isBefore(old.timestamp()) ? old : neu);
    }

    /**
     * @param ga the group address
     * @return the last telegram with a value, or empty
     */
    public Optional<Telegram> get(GroupAddress ga) {
        return Optional.ofNullable(last.get(ga));
    }

    /**
     * @return all last telegrams
     */
    public Collection<Telegram> all() {
        return last.values();
    }

    /**
     * @return the number of group addresses with a value
     */
    public int size() {
        return last.size();
    }
}
