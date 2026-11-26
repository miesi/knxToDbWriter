/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.knx;

import de.mieslinger.myknxreader.ga.GaCatalog;
import de.mieslinger.myknxreader.ga.GaEntry;
import java.time.Instant;
import tuwien.auto.calimero.GroupAddress;
import tuwien.auto.calimero.IndividualAddress;

/**
 * One group telegram from the KNX bus, or one telegram that this service sent.
 *
 * @param timestamp the time when the service received or sent the telegram
 * @param type write, read or response
 * @param source the individual address of the device that sent the telegram
 * @param destination the group address
 * @param entry the group address from the ETS export, or null if the export
 * does not contain the address
 * @param value the value, or null for a read request
 * @param local true if this service sent the telegram (REST API)
 */
public record Telegram(Instant timestamp, TelegramType type, IndividualAddress source,
        GroupAddress destination, GaEntry entry, DecodedValue value, boolean local) {

    /**
     * Makes a telegram and converts the data with the datapoint type from the
     * catalog.
     *
     * @param type the type
     * @param source the sender
     * @param destination the group address
     * @param asdu the data of the telegram
     * @param catalog the group addresses from the ETS export
     * @param local true if this service sent the telegram
     * @return the telegram
     */
    public static Telegram of(TelegramType type, IndividualAddress source, GroupAddress destination,
            byte[] asdu, GaCatalog catalog, boolean local) {
        GaEntry entry = catalog.get(destination).orElse(null);
        DecodedValue value = type == TelegramType.READ ? null : DptCodec.decode(entry, asdu);
        return new Telegram(Instant.now(), type, source, destination, entry, value, local);
    }

    /**
     * @return true if the telegram has a value (write or response)
     */
    public boolean hasValue() {
        return value != null;
    }
}
