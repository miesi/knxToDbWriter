/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader;

import com.sampullara.cli.Args;
import com.sampullara.cli.Argument;
import de.mieslinger.myknxreader.ga.DptIds;
import de.mieslinger.myknxreader.ga.GaCatalog;
import de.mieslinger.myknxreader.ga.GaEntry;
import de.mieslinger.myknxreader.ga.GroupAddressFile;
import de.mieslinger.myknxreader.knx.CalimeroBus;
import de.mieslinger.myknxreader.knx.DecodedValue;
import de.mieslinger.myknxreader.knx.DptCodec;
import de.mieslinger.myknxreader.knx.KnxBus;
import de.mieslinger.myknxreader.knx.Telegram;
import de.mieslinger.myknxreader.knx.ValueException;
import de.mieslinger.myknxreader.log.LogSetup;
import de.mieslinger.myknxreader.web.Addresses;
import java.io.PrintStream;
import java.net.NetworkInterface;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import tuwien.auto.calimero.GroupAddress;
import tuwien.auto.calimero.IndividualAddress;
import tuwien.auto.calimero.dptxlator.DPTXlator;

/**
 * Command line tool to send KNX group telegrams. Use it to test the service.
 * <p>
 * Examples:
 * <pre>
 * knx-send -m -i lo0 -a 1.1.23 -t 1.001 1/0/9 ein
 * knx-send -m -i eth0 -a 1.1.24 -f ga.csv 5/0/1 21,5
 * knx-send -g 192.168.178.1 -t 1.001 -r 1/0/10
 * </pre> With multicast (-m), the option -a sets the source address. Thus one
 * call can simulate a device. With the tunnel (-g), the KNX IP interface sets
 * the source address, and the telegram goes to the KNX bus of the house.
 * <p>
 * Exit codes: 0 sent (or response received), 1 incorrect arguments or value, 2
 * no response, 3 connection error.
 */
public final class KnxSend {

    /** The command line options. */
    static final class Options {

        @Argument(alias = "g", description = "KNX IP interface for the KNXnet/IP tunnel")
        String gateway;

        @Argument(alias = "m", description = "Use KNXnet/IP routing (multicast 224.0.23.12) and not the tunnel")
        Boolean multicast = false;

        @Argument(alias = "i", description = "Network interface for multicast, for example eth0 or lo0")
        String multicastInterface = "lo0";

        @Argument(alias = "a", description = "Source address for multicast (simulated device)")
        String sourceAddress = "1.1.250";

        @Argument(alias = "t", description = "Datapoint type, for example 1.001, 5.001, 9.001 or DPST-9-1")
        String dpt;

        @Argument(alias = "f", description = "ETS group address export. The tool uses the datapoint type from this file.")
        String gaFile;

        @Argument(alias = "cs", description = "Character set of the group address file")
        String gaCharset = "ISO-8859-1";

        @Argument(alias = "r", description = "Send a read request and show the response")
        Boolean read = false;

        @Argument(alias = "w", description = "Time in seconds to wait for the response")
        Integer waitSeconds = 3;

        @Argument(alias = "d", description = "Write debug messages to stderr")
        Boolean debug = false;

        @Argument(alias = "h", description = "Show this help")
        Boolean help = false;
    }

    private KnxSend() {
    }

    /**
     * @param args the options, then the group address and (without -r) the
     * value
     */
    public static void main(String[] args) {
        System.exit(run(args, System.out, System.err));
    }

    /**
     * Starts the tool. The tests use this method.
     *
     * @param args the command line
     * @param out the output for the result
     * @param err the output for errors
     * @return the exit code
     */
    public static int run(String[] args, PrintStream out, PrintStream err) {
        Options o = new Options();
        List<String> rest;
        try {
            rest = Args.parse(o, args);
        } catch (IllegalArgumentException e) {
            err.println("Fehler: " + e.getMessage());
            usage(err, o);
            return 1;
        }
        if (o.help) {
            usage(out, o);
            return 0;
        }
        LogSetup.forCommandLine("knx-send", o.debug);
        int expected = o.read ? 1 : 2;
        if (rest.size() != expected) {
            err.println(o.read ? "Fehler: Mit -r braucht das Tool genau eine Gruppenadresse."
                    : "Fehler: Das Tool braucht eine Gruppenadresse und einen Wert.");
            usage(err, o);
            return 1;
        }
        if (!o.multicast && o.gateway == null) {
            err.println("Fehler: Option -g (Tunnel) oder -m (Multicast) fehlt.");
            usage(err, o);
            return 1;
        }
        Optional<GroupAddress> oga = Addresses.groupAddress(rest.get(0));
        if (oga.isEmpty()) {
            err.println("Fehler: Ungültige Gruppenadresse: " + rest.get(0) + " (Format: 1/0/9)");
            return 1;
        }
        GroupAddress ga = oga.get();
        GaCatalog catalog;
        String dptId;
        boolean withUnit = true;
        try {
            catalog = o.gaFile == null ? GaCatalog.empty()
                    : GroupAddressFile.load(Path.of(o.gaFile), Charset.forName(o.gaCharset));
            Optional<GaEntry> entry = catalog.get(ga);
            if (o.dpt != null) {
                dptId = DptIds.normalize(o.dpt);
                if (dptId == null) {
                    err.println("Fehler: Unbekanntes Format des Datenpunkttyps: " + o.dpt);
                    return 1;
                }
            } else if (entry.isPresent() && entry.get().hasDpt()) {
                dptId = entry.get().dptId();
                withUnit = entry.get().subtypeKnown();
            } else {
                err.println("Fehler: Der Datenpunkttyp fehlt. Option -t oder -f mit einer ETS-Datei, die "
                        + ga + " mit DPT enthält.");
                return 1;
            }
        } catch (Exception e) {
            err.println("Fehler: Die ETS-Datei ist nicht lesbar: " + e.getMessage());
            return 1;
        }

        DPTXlator data = null;
        if (!o.read) {
            try {
                data = DptCodec.encodeText(dptId, rest.get(1));
            } catch (ValueException e) {
                err.println("Fehler: " + e.getMessage());
                return 1;
            }
        }

        try (KnxBus bus = createBus(o)) {
            bus.start(catalog, t -> {
            }, () -> {
            });
            if (o.read) {
                Optional<Telegram> response = bus.read(ga, dptId, Duration.ofSeconds(o.waitSeconds));
                if (response.isEmpty()) {
                    err.println("Keine Antwort von " + ga + " nach " + o.waitSeconds + " s");
                    return 2;
                }
                Telegram t = response.get();
                DecodedValue v = t.entry() == null ? DptCodec.decode(dptId, withUnit, hexToBytes(t.value().asdu())) : t.value();
                out.println("Antwort: " + ga + " (" + dptId + ") = " + v.formatted() + ", Wert " + v.value()
                        + ", ASDU " + v.asdu() + ", Quelle " + t.source());
                return 0;
            }
            IndividualAddress src = bus.write(ga, data);
            DecodedValue v = DptCodec.decode(dptId, withUnit, data.getData());
            out.println("Gesendet: " + ga + " (" + dptId + ") = " + v.formatted() + ", Wert " + v.value()
                    + ", ASDU " + v.asdu() + ", Quelle " + src);
            return 0;
        } catch (Exception e) {
            err.println("Fehler: Keine Verbindung zum KNX-Bus: " + e.getMessage());
            return 3;
        }
    }

    private static KnxBus createBus(Options o) throws Exception {
        if (o.multicast) {
            NetworkInterface netIf = NetworkInterface.getByName(o.multicastInterface);
            if (netIf == null) {
                throw new IllegalArgumentException("Die Netzwerkschnittstelle " + o.multicastInterface + " gibt es nicht");
            }
            return CalimeroBus.routing(netIf, new IndividualAddress(o.sourceAddress));
        }
        if (o.gateway == null) {
            throw new IllegalArgumentException("Option -g (Tunnel) oder -m (Multicast) fehlt");
        }
        return CalimeroBus.tunnel(o.gateway);
    }

    private static byte[] hexToBytes(String hex) {
        return java.util.HexFormat.of().parseHex(hex);
    }

    private static void usage(PrintStream s, Options o) {
        s.println("Usage: knx-send [options] <group address> <value>");
        s.println("       knx-send [options] -r <group address>");
        s.println("Examples:");
        s.println("  knx-send -m -i lo0 -a 1.1.23 -t 1.001 1/0/9 ein");
        s.println("  knx-send -m -i eth0 -f /etc/knx-logger/ga.csv 5/0/1 21.5");
        s.println("  knx-send -g 192.168.178.1 -t 1.001 -r 1/0/10");
        Args.usage(s, o);
    }
}
