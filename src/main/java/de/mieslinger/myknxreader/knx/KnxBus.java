/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.knx;

import de.mieslinger.myknxreader.ga.GaCatalog;
import java.time.Duration;
import java.util.Optional;
import java.util.function.Consumer;
import tuwien.auto.calimero.GroupAddress;
import tuwien.auto.calimero.IndividualAddress;
import tuwien.auto.calimero.dptxlator.DPTXlator;

/**
 * The connection to the KNX bus. {@link CalimeroBus} connects through a
 * KNXnet/IP tunnel or KNXnet/IP routing (multicast). The tests use a fake
 * bus.
 */
public interface KnxBus extends AutoCloseable {

    /**
     * Connects to the bus. After this call, the bus gives each received group
     * telegram to the sink.
     *
     * @param catalog the group addresses for the conversion of the values
     * @param sink receives the telegrams. The bus calls the sink from its
     * receiver thread.
     * @param onLinkLost the bus calls this function one time if the
     * connection closes
     * @throws Exception if the connection fails
     */
    void start(GaCatalog catalog, Consumer<Telegram> sink, Runnable onLinkLost) throws Exception;

    /**
     * Sends a GroupValueWrite.
     *
     * @param ga the group address
     * @param value the translator with the data
     * @return the individual address that is the source of the telegram
     * @throws Exception if the bus is not connected or the send fails
     */
    IndividualAddress write(GroupAddress ga, DPTXlator value) throws Exception;

    /**
     * Sends a GroupValueRead and waits for the response.
     *
     * @param ga the group address
     * @param dptId the datapoint type of the address
     * @param timeout the maximum time to wait
     * @return the response, or empty if no device sent a response
     * @throws Exception if the bus is not connected or the send fails
     */
    Optional<Telegram> read(GroupAddress ga, String dptId, Duration timeout) throws Exception;

    /**
     * @return true if the connection to the bus is open
     */
    boolean isConnected();

    /**
     * @return a German text for the status page, for example "Tunnel zu
     * 192.168.178.1:3671"
     */
    String description();

    /**
     * Closes the connection. The bus does not call onLinkLost after this
     * call.
     */
    @Override
    void close();
}
