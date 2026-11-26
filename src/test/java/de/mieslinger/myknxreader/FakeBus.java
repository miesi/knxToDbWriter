/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader;

import de.mieslinger.myknxreader.ga.GaCatalog;
import de.mieslinger.myknxreader.knx.DptCodec;
import de.mieslinger.myknxreader.knx.KnxBus;
import de.mieslinger.myknxreader.knx.Telegram;
import de.mieslinger.myknxreader.knx.TelegramType;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import tuwien.auto.calimero.GroupAddress;
import tuwien.auto.calimero.IndividualAddress;
import tuwien.auto.calimero.KNXFormatException;
import tuwien.auto.calimero.dptxlator.DPTXlator;

/**
 * A KNX bus for the tests. It keeps the sent telegrams and gives injected
 * telegrams to the service.
 */
public final class FakeBus implements KnxBus {

    /**
     * A sent telegram.
     *
     * @param ga the group address
     * @param asdu the data as hexadecimal digits
     */
    public record Written(GroupAddress ga, String asdu) {

    }

    /** The individual address of the fake bus. */
    public static final IndividualAddress OWN = new IndividualAddress(1, 1, 250);

    private final List<Written> writes = new CopyOnWriteArrayList<>();
    private volatile GaCatalog catalog = GaCatalog.empty();
    private volatile Consumer<Telegram> sink = t -> {
    };
    private volatile boolean connected = true;

    @Override
    public void start(GaCatalog catalog, Consumer<Telegram> sink, Runnable onLinkLost) {
        this.catalog = catalog;
        this.sink = sink;
    }

    /**
     * Gives a telegram to the service, as if a device sent it.
     *
     * @param type the type
     * @param src the sender, for example "1.1.5"
     * @param ga the group address, for example "1/0/2"
     * @param asdu the data as hexadecimal digits
     */
    public void inject(TelegramType type, String src, String ga, String asdu) {
        try {
            sink.accept(Telegram.of(type, new IndividualAddress(src), new GroupAddress(ga),
                    HexFormat.of().parseHex(asdu), catalog, false));
        } catch (KNXFormatException e) {
            throw new IllegalArgumentException(e);
        }
    }

    @Override
    public IndividualAddress write(GroupAddress ga, DPTXlator value) {
        writes.add(new Written(ga, DptCodec.hex(value.getData())));
        return OWN;
    }

    @Override
    public Optional<Telegram> read(GroupAddress ga, String dptId, Duration timeout) {
        return Optional.empty();
    }

    /**
     * @return the sent telegrams
     */
    public List<Written> writes() {
        return writes;
    }

    /**
     * @param connected the connection state for isConnected()
     */
    public void setConnected(boolean connected) {
        this.connected = connected;
    }

    @Override
    public boolean isConnected() {
        return connected;
    }

    @Override
    public String description() {
        return "Test-Bus";
    }

    @Override
    public void close() {
        connected = false;
    }
}
