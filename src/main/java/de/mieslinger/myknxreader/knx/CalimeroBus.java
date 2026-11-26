/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.knx;

import de.mieslinger.myknxreader.ga.DptIds;
import de.mieslinger.myknxreader.ga.GaCatalog;
import de.mieslinger.myknxreader.log.Kv;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tuwien.auto.calimero.DetachEvent;
import tuwien.auto.calimero.GroupAddress;
import tuwien.auto.calimero.IndividualAddress;
import tuwien.auto.calimero.KNXTimeoutException;
import tuwien.auto.calimero.datapoint.StateDP;
import tuwien.auto.calimero.dptxlator.DPTXlator;
import tuwien.auto.calimero.link.KNXNetworkLink;
import tuwien.auto.calimero.link.KNXNetworkLinkIP;
import tuwien.auto.calimero.link.medium.KNXMediumSettings;
import tuwien.auto.calimero.link.medium.TPSettings;
import tuwien.auto.calimero.process.ProcessCommunicator;
import tuwien.auto.calimero.process.ProcessCommunicatorImpl;
import tuwien.auto.calimero.process.ProcessEvent;
import tuwien.auto.calimero.process.ProcessListener;

/**
 * The connection to the KNX bus with Calimero.
 * <ul>
 * <li>Tunnel: KNXnet/IP tunneling to a KNX IP interface (UDP port 3671). The
 * interface gives the individual address. An interface has a limited number
 * of tunnels (usually 1 to 8).</li>
 * <li>Routing: KNXnet/IP routing with the multicast group 224.0.23.12. This
 * service uses its own individual address. The KNX IP router must send the
 * telegrams between the IP network and the TP line (filter table).</li>
 * </ul>
 * If the connection closes, the bus calls onLinkLost. The service then stops,
 * and systemd or SMF starts it again.
 */
public final class CalimeroBus implements KnxBus, ProcessListener {

    private static final Logger logger = LoggerFactory.getLogger(CalimeroBus.class);
    /** UDP port of KNXnet/IP. */
    public static final int KNXNET_IP_PORT = 3671;

    private final InetSocketAddress gateway;
    private final NetworkInterface netIf;
    private final IndividualAddress ownAddress;
    private final Map<GroupAddress, CompletableFuture<Telegram>> pendingReads = new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean lostReported = new AtomicBoolean();

    private volatile GaCatalog catalog = GaCatalog.empty();
    private volatile Consumer<Telegram> sink = t -> {
    };
    private volatile Runnable onLinkLost = () -> {
    };
    private volatile KNXNetworkLink link;
    private volatile ProcessCommunicator pc;

    private CalimeroBus(InetSocketAddress gateway, NetworkInterface netIf, IndividualAddress ownAddress) {
        this.gateway = gateway;
        this.netIf = netIf;
        this.ownAddress = ownAddress;
    }

    /**
     * Makes a bus that connects through a KNXnet/IP tunnel.
     *
     * @param host the KNX IP interface, for example "192.168.178.1"
     * @return the bus. Call {@link #start} to connect.
     */
    public static CalimeroBus tunnel(String host) {
        return new CalimeroBus(new InetSocketAddress(host, KNXNET_IP_PORT), null, null);
    }

    /**
     * Makes a bus that uses KNXnet/IP routing (multicast).
     *
     * @param netIf the network interface for the multicast group
     * @param ownAddress the individual address of this service. Use an
     * address that no device in the installation uses.
     * @return the bus. Call {@link #start} to connect.
     */
    public static CalimeroBus routing(NetworkInterface netIf, IndividualAddress ownAddress) {
        return new CalimeroBus(null, netIf, ownAddress);
    }

    @Override
    public void start(GaCatalog catalog, Consumer<Telegram> sink, Runnable onLinkLost) throws Exception {
        this.catalog = catalog;
        this.sink = sink;
        this.onLinkLost = onLinkLost;
        if (gateway != null) {
            link = KNXNetworkLinkIP.newTunnelingLink(null, gateway, false, new TPSettings());
        } else {
            KNXMediumSettings settings = KNXMediumSettings.create(KNXMediumSettings.MEDIUM_KNXIP, ownAddress);
            link = KNXNetworkLinkIP.newRoutingLink(netIf, KNXNetworkLinkIP.DefaultMulticast, settings);
        }
        pc = new ProcessCommunicatorImpl(link);
        pc.addProcessListener(this);
        logger.info(Kv.msg("The KNX link is open.", "link", description(), "own_address", sourceAddress()));

        Thread watchdog = new Thread(this::watchLink, "knx-link-watchdog");
        watchdog.setDaemon(true);
        watchdog.start();
    }

    /**
     * Examines the link one time each second. Calimero does not always send
     * a detach event when the link closes.
     */
    private void watchLink() {
        try {
            while (!closed.get()) {
                KNXNetworkLink l = link;
                if (l == null || !l.isOpen()) {
                    linkLost("The KNX link is closed.");
                    return;
                }
                Thread.sleep(1000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void linkLost(String reason) {
        if (closed.get() || !lostReported.compareAndSet(false, true)) {
            return;
        }
        logger.error(Kv.msg(reason, "link", description()));
        onLinkLost.run();
    }

    @Override
    public IndividualAddress write(GroupAddress ga, DPTXlator value) throws Exception {
        ProcessCommunicator p = pc;
        if (p == null || !isConnected()) {
            throw new IllegalStateException("Keine Verbindung zum KNX-Bus");
        }
        synchronized (this) {
            p.write(ga, value);
        }
        return sourceAddress();
    }

    @Override
    public Optional<Telegram> read(GroupAddress ga, String dptId, Duration timeout) throws Exception {
        ProcessCommunicator p = pc;
        if (p == null || !isConnected()) {
            throw new IllegalStateException("Keine Verbindung zum KNX-Bus");
        }
        CompletableFuture<Telegram> response = new CompletableFuture<>();
        pendingReads.put(ga, response);
        try {
            synchronized (this) {
                p.responseTimeout(timeout);
                p.read(new StateDP(ga, "", DptIds.mainNumber(dptId), dptId));
            }
            // Calimero gives the response also to the listener. The listener
            // knows the source address and the data.
            return Optional.of(response.get(2, TimeUnit.SECONDS));
        } catch (KNXTimeoutException | TimeoutException e) {
            return Optional.empty();
        } finally {
            pendingReads.remove(ga, response);
        }
    }

    @Override
    public boolean isConnected() {
        KNXNetworkLink l = link;
        return l != null && l.isOpen();
    }

    @Override
    public String description() {
        if (gateway != null) {
            return "Tunnel zu " + gateway.getHostString() + ":" + gateway.getPort();
        }
        return "Multicast " + KNXNetworkLinkIP.DefaultMulticast.getHostAddress()
                + " auf " + (netIf == null ? "?" : netIf.getName()) + " als " + ownAddress;
    }

    /**
     * @return the individual address of this service on the bus. For a
     * tunnel, the KNX IP interface gives this address.
     */
    private IndividualAddress sourceAddress() {
        KNXNetworkLink l = link;
        if (l == null) {
            return ownAddress;
        }
        KNXMediumSettings s = l.getKNXMedium();
        return s.assignedAddress().orElse(s.getDeviceAddress());
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        ProcessCommunicator p = pc;
        if (p != null) {
            p.detach();
        }
        KNXNetworkLink l = link;
        if (l != null) {
            l.close();
        }
    }

    @Override
    public void groupWrite(ProcessEvent e) {
        receive(TelegramType.WRITE, e);
    }

    @Override
    public void groupReadRequest(ProcessEvent e) {
        receive(TelegramType.READ, e);
    }

    @Override
    public void groupReadResponse(ProcessEvent e) {
        receive(TelegramType.RESPONSE, e);
    }

    @Override
    public void detached(DetachEvent e) {
        linkLost("The KNX process communicator is detached from the link.");
    }

    private void receive(TelegramType type, ProcessEvent e) {
        try {
            Telegram t = Telegram.of(type, e.getSourceAddr(), e.getDestination(), e.getASDU(), catalog, false);
            if (type == TelegramType.RESPONSE) {
                CompletableFuture<Telegram> f = pendingReads.get(e.getDestination());
                if (f != null) {
                    f.complete(t);
                }
            }
            sink.accept(t);
        } catch (RuntimeException ex) {
            logger.warn(Kv.msg("The service cannot process a telegram.",
                    "src", e.getSourceAddr(), "dst", e.getDestination()), ex);
        }
    }
}
