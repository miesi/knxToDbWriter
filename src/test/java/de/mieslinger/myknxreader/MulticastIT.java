/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import de.mieslinger.myknxreader.knx.CalimeroBus;
import de.mieslinger.myknxreader.knx.Telegram;
import de.mieslinger.myknxreader.web.Json;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.NetworkInterface;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tuwien.auto.calimero.GroupAddress;
import tuwien.auto.calimero.IndividualAddress;

/**
 * The full path with KNXnet/IP routing (multicast 224.0.23.12) on the
 * loopback interface: knx-send sends, the service receives. A second
 * Calimero link receives the telegrams that the service sends after a PUT.
 * <p>
 * For this test, a loopback interface with multicast is necessary (macOS: lo0, Linux:
 * lo). Without it, the test is skipped.
 */
class MulticastIT {

    @TempDir
    static Path tmp;

    private static KnxLoggerService service;
    private static CalimeroBus listener;
    private static final List<Telegram> heard = new CopyOnWriteArrayList<>();
    private static String loopback;
    private static String base;

    @BeforeAll
    static void start() throws Exception {
        Optional<NetworkInterface> lo = NetworkInterface.networkInterfaces()
                .filter(n -> {
                    try {
                        return n.isUp() && n.isLoopback() && n.supportsMulticast();
                    } catch (Exception e) {
                        return false;
                    }
                }).findFirst();
        assumeTrue(lo.isPresent(), "no loopback interface with multicast");
        loopback = lo.get().getName();
        TestDb.reset();
        Config cfg = ServiceIT.config(tmp);
        cfg.multicast = true;
        cfg.multicastInterface = loopback;
        cfg.multicastAddress = "1.1.250";
        service = KnxLoggerService.start(cfg, KnxLogger.createBus(cfg), () -> {
        });
        base = "http://127.0.0.1:" + service.httpPort();

        listener = CalimeroBus.routing(lo.get(), new IndividualAddress(1, 1, 251));
        listener.start(TestData.catalog(), heard::add, () -> {
        });
    }

    @AfterAll
    static void stop() {
        if (listener != null) {
            listener.close();
        }
        if (service != null) {
            service.close();
        }
    }

    private static JsonNode get(String path) throws Exception {
        return Json.MAPPER.readTree(HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(base + path)).build(),
                HttpResponse.BodyHandlers.ofString()).body());
    }

    private static int send(String... args) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int code = KnxSend.run(args, new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err, true, StandardCharsets.UTF_8));
        System.out.println("knx-send " + String.join(" ", args) + " -> " + code + ": " + out.toString(StandardCharsets.UTF_8).trim()
                + err.toString(StandardCharsets.UTF_8).trim());
        return code;
    }

    @Test
    void knxSendToService() throws Exception {
        assertEquals(0, send("-m", "-i", loopback, "-a", "1.1.23", "-t", "1.001", "1/0/2", "ein"));
        JsonNode j = null;
        for (int i = 0; i < 50; i++) {
            j = get("/api/ga/1/0/2");
            if (!j.get("value").isNull()) {
                break;
            }
            Thread.sleep(100);
        }
        assertEquals(1, j.get("value").intValue(), j.toString());
        assertEquals("1.1.23", j.get("source").stringValue());

        assertEquals(0, send("-m", "-i", loopback, "-a", "1.1.24", "-f", TestData.path().toString(), "5/0/0", "21,5"));
        for (int i = 0; i < 50; i++) {
            j = get("/api/ga/5/0/0");
            if (!j.get("value").isNull()) {
                break;
            }
            Thread.sleep(100);
        }
        assertEquals("21.5 °C", j.get("formatted").stringValue(), j.toString());
        assertEquals("1.1.24", j.get("source").stringValue());
    }

    @Test
    void putFromServiceReachesTheBus() throws Exception {
        HttpResponse<String> r = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(base + "/api/ga/1/1/0"))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{\"value\": 40}")).build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(202, r.statusCode(), r.body());
        GroupAddress ga = new GroupAddress(1, 1, 0);
        Telegram t = null;
        for (int i = 0; i < 50 && t == null; i++) {
            t = heard.stream().filter(x -> x.destination().equals(ga)).findFirst().orElse(null);
            Thread.sleep(100);
        }
        assertTrue(t != null, "the listener did not receive the telegram");
        assertEquals("1.1.250", t.source().toString());
        assertEquals("40 %", t.value().formatted());
    }

    @Test
    void readWithoutResponse() {
        // No device on the loopback interface answers a read request.
        assertEquals(2, send("-m", "-i", loopback, "-t", "1.001", "-w", "1", "-r", "1/0/2"));
    }

    @Test
    void wrongArguments() {
        assertEquals(1, send("-m", "-i", loopback, "1/0/2", "ein"));
        assertEquals(1, send("-m", "-i", loopback, "-t", "5.001", "1/1/0", "300"));
        assertEquals(1, send("-t", "1.001", "1/0/2", "ein"));
        assertEquals(1, send("-m", "-t", "1.001", "1/0/99/1", "ein"));
        assertEquals(0, send("-h"));
    }
}
