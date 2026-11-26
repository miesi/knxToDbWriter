/*
 * SPDX-License-Identifier: MIT
 * Copyright 2019-2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader;

import com.sampullara.cli.Args;
import de.mieslinger.myknxreader.knx.CalimeroBus;
import de.mieslinger.myknxreader.knx.KnxBus;
import de.mieslinger.myknxreader.log.Kv;
import de.mieslinger.myknxreader.log.LogSetup;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tuwien.auto.calimero.IndividualAddress;
import tuwien.auto.calimero.KNXFormatException;

/**
 * The main class of the service: reads KNX group telegrams, writes them into
 * MariaDB and shows them on web pages and in a REST API.
 * <p>
 * If the KNX connection closes, the service stops with exit code 1. systemd
 * (Restart=always) or SMF then starts it again.
 */
public final class KnxLogger {

    private static final Logger logger = LoggerFactory.getLogger(KnxLogger.class);

    private KnxLogger() {
    }

    /**
     * @param args the command line options, see {@link Config}
     */
    public static void main(String[] args) {
        Config cfg = new Config();
        List<String> extra;
        try {
            extra = Args.parse(cfg, args);
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            Args.usage(System.err, cfg);
            System.exit(2);
            return;
        }
        if (cfg.help) {
            Args.usage(System.out, cfg);
            return;
        }
        LogSetup.forService("knx-logger", cfg.debug);
        if (!extra.isEmpty()) {
            logger.warn(Kv.msg("The service ignores unknown command line arguments.", "arguments", String.join(" ", extra)));
        }
        try {
            KnxBus bus = createBus(cfg);
            KnxLoggerService service = KnxLoggerService.start(cfg, bus, () -> {
                logger.error(Kv.msg("The KNX connection is lost. The service stops. systemd or SMF starts it again."));
                System.exit(1);
            });
            Runtime.getRuntime().addShutdownHook(new Thread(service::close, "shutdown"));
            service.await();
        } catch (Exception e) {
            logger.error(Kv.msg("The service cannot start.", "error", e.getMessage()), e);
            System.exit(1);
        }
    }

    /**
     * Makes the KNX connection from the options: -m selects routing
     * (multicast), else the tunnel.
     *
     * @param cfg the configuration
     * @return the bus (not started)
     * @throws SocketException if the network interface is not readable
     * @throws KNXFormatException if the individual address has an incorrect format
     */
    static KnxBus createBus(Config cfg) throws SocketException, KNXFormatException {
        if (cfg.multicast) {
            NetworkInterface netIf = NetworkInterface.getByName(cfg.multicastInterface);
            if (netIf == null) {
                throw new SocketException("The network interface " + cfg.multicastInterface + " does not exist.");
            }
            return CalimeroBus.routing(netIf, new IndividualAddress(cfg.multicastAddress));
        }
        return CalimeroBus.tunnel(cfg.gateway);
    }
}
