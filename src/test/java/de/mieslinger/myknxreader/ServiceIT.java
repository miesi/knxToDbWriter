/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import de.mieslinger.myknxreader.knx.TelegramType;
import de.mieslinger.myknxreader.web.Json;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/**
 * The full service with MariaDB, an HTTP server and a fake KNX
 * bus.
 */
class ServiceIT {

    @TempDir
    static Path tmp;

    private static final FakeBus bus = new FakeBus();
    private static final HttpClient http = HttpClient.newHttpClient();
    private static KnxLoggerService service;
    private static String base;

    static Config config(Path tmp) throws Exception {
        Path pw = tmp.resolve("db.password");
        Files.writeString(pw, TestDb.password() + "\n");
        Files.setPosixFilePermissions(pw, PosixFilePermissions.fromString("rw-------"));
        Config cfg = new Config();
        cfg.gaFile = TestData.path().toString();
        cfg.jdbcUrl = TestDb.url();
        cfg.dbUser = TestDb.user();
        cfg.dbPasswordFile = pw.toString();
        cfg.httpBind = "127.0.0.1";
        cfg.httpPort = 0;
        return cfg;
    }

    @BeforeAll
    static void start() throws Exception {
        TestDb.reset();
        service = KnxLoggerService.start(config(tmp), bus, () -> {
        });
        base = "http://127.0.0.1:" + service.httpPort();
    }

    @AfterAll
    static void stop() {
        if (service != null) {
            service.close();
        }
    }

    private static HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(base + path)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> put(String path, String body) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(base + path))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static JsonNode json(HttpResponse<String> r) {
        return Json.MAPPER.readTree(r.body());
    }

    private static void awaitDb() throws InterruptedException {
        assertTrue(service.dbWriter().awaitIdle(Duration.ofSeconds(10)), "the database writer is not idle");
    }

    @Test
    void getWithoutValue() throws Exception {
        HttpResponse<String> r = get("/api/ga/2/0/1");
        assertEquals(200, r.statusCode());
        JsonNode j = json(r);
        assertEquals("2/0/1", j.get("groupAddress").stringValue());
        assertEquals("Diele - Schalten", j.get("name").stringValue());
        assertEquals("1.001", j.get("dpt").stringValue());
        assertTrue(j.get("value").isNull());
        assertTrue(j.get("asdu").isNull());
    }

    @Test
    void getAfterTelegram() throws Exception {
        bus.inject(TelegramType.WRITE, "1.1.5", "1/0/2", "01");
        JsonNode j = json(get("/api/ga/1/0/2"));
        assertEquals(1, j.get("value").intValue());
        assertEquals("on", j.get("formatted").stringValue());
        assertEquals("01", j.get("asdu").stringValue());
        assertEquals("1.1.5", j.get("source").stringValue());
        assertEquals("write", j.get("type").stringValue());

        bus.inject(TelegramType.RESPONSE, "1.1.6", "5/2/0", "34c4");
        j = json(get("/api/ga/5/2/0"));
        assertEquals("780.8 ppm", j.get("formatted").stringValue());
        assertEquals(780.8, j.get("value").doubleValue());
        assertEquals("response", j.get("type").stringValue());

        bus.inject(TelegramType.WRITE, "1.1.6", "4/4/0", "48616c6c6f000000000000000000");
        j = json(get("/api/ga/4/4/0"));
        assertEquals("Hallo", j.get("formatted").stringValue());
        assertEquals("Hallo", j.get("value").stringValue());
    }

    @Test
    void lists() throws Exception {
        assertEquals(40, json(get("/api/ga")).size() - countUnknown());
        assertEquals(12, json(get("/api/ga/1/0")).size());
        assertEquals(22, json(get("/api/ga/1")).size());
        assertEquals(404, get("/api/ga/1/0/99").statusCode());
        assertEquals(400, get("/api/ga/1/0/x").statusCode());
        assertEquals(404, get("/api/nix").statusCode());
    }

    private static int countUnknown() throws Exception {
        int n = 0;
        for (JsonNode e : json(get("/api/ga"))) {
            if (e.get("name").isNull()) {
                n++;
            }
        }
        return n;
    }

    @Test
    void putSendsAWriteAndUpdatesTheCache() throws Exception {
        HttpResponse<String> r = put("/api/ga/1/0/1", "{\"value\": 1}");
        assertEquals(202, r.statusCode(), r.body());
        assertTrue(bus.writes().contains(new FakeBus.Written(new tuwien.auto.calimero.GroupAddress(1, 0, 1), "01")));
        JsonNode j = json(get("/api/ga/1/0/1"));
        assertEquals(1, j.get("value").intValue());
        assertEquals(FakeBus.OWN.toString(), j.get("source").stringValue());

        r = put("/api/ga/1/1/0", "{\"value\": 23}");
        assertEquals(202, r.statusCode(), r.body());
        assertEquals("23.1 %", json(r).get("formatted").stringValue());
        assertEquals("3b", json(r).get("asdu").stringValue());

        awaitDb();
        List<String> src = TestDb.column("select src_addr from knx_log where dst_addr = '1/1/0'");
        assertEquals(List.of(FakeBus.OWN.toString()), src);
    }

    @Test
    void putErrors() throws Exception {
        HttpResponse<String> r = put("/api/ga/1/1/0", "{\"value\": 300}");
        assertEquals(400, r.statusCode());
        assertTrue(json(r).get("error").stringValue().contains("5.001"), r.body());
        assertEquals(400, put("/api/ga/1/0/1", "{\"value\": 2}").statusCode());
        assertEquals(400, put("/api/ga/1/0/1", "kein json").statusCode());
        assertEquals(400, put("/api/ga/1/0/1", "{\"wert\": 1}").statusCode());
        assertEquals(409, put("/api/ga/1/0/9", "{\"value\": 1}").statusCode());
        assertEquals(404, put("/api/ga/9/9/9", "{\"value\": 1}").statusCode());
        assertEquals(404, put("/api/ga/1/0", "{\"value\": 1}").statusCode());
        bus.setConnected(false);
        try {
            assertEquals(503, put("/api/ga/1/0/1", "{\"value\": 1}").statusCode());
        } finally {
            bus.setConnected(true);
        }
    }

    @Test
    void liveEvents() throws Exception {
        HttpResponse<InputStream> r = http.send(HttpRequest.newBuilder(URI.create(base + "/api/events")).build(),
                HttpResponse.BodyHandlers.ofInputStream());
        assertEquals(200, r.statusCode());
        assertTrue(r.headers().firstValue("Content-Type").orElse("").startsWith("text/event-stream"));
        CompletableFuture<String> data = CompletableFuture.supplyAsync(() -> {
            try (BufferedReader in = new BufferedReader(new InputStreamReader(r.body(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = in.readLine()) != null) {
                    if (line.startsWith("data: ") && line.contains("\"5/0/0\"")) {
                        return line.substring(6);
                    }
                }
                return null;
            } catch (Exception e) {
                return "error: " + e;
            }
        });
        // Wait until the connection is in the list of the server.
        for (int i = 0; i < 50 && service.context().live().count() == 0; i++) {
            Thread.sleep(100);
        }
        bus.inject(TelegramType.WRITE, "1.1.7", "5/0/0", "0c33");
        JsonNode j = Json.MAPPER.readTree(data.get(5, TimeUnit.SECONDS));
        assertEquals("21.5 °C", j.get("formatted").stringValue());
        assertEquals("1.1.7", j.get("source").stringValue());
        r.body().close();
    }

    @Test
    void databaseRows() throws Exception {
        bus.inject(TelegramType.WRITE, "1.1.8", "5/0/1", "0c33");
        bus.inject(TelegramType.READ, "1.1.9", "1/0/4", "00");
        bus.inject(TelegramType.WRITE, "1.1.9", "7/7/7", "01");
        bus.inject(TelegramType.WRITE, "1.1.9", "1/0/9", "01");
        awaitDb();
        assertEquals(List.of("21.5|9.001|write|0c33|Sensorwerte-Temperaturen-Außen-Wetterstation"),
                TestDb.column("select concat(value, '|', dpt, '|', ev_type, '|', asdu, '|', dst_desc) from knx_log where dst_addr = '5/0/1'"));
        assertEquals(List.of("21.5"), TestDb.column("select value from data_5_0_1_9_001"));
        // read request: no value, no data table
        assertEquals(List.of("read||1.1.9"), TestDb.column("select concat(ev_type, '|', value, '|', src_addr) from knx_log where dst_addr = '1/0/4'"));
        // address not in the ETS export: hex value, no name, no DPT
        assertEquals(List.of("0x01||1"), TestDb.column("select concat(value, '|', dpt, '|', dst_desc is null) from knx_log where dst_addr = '7/7/7'"));
        // address without DPT
        assertEquals(List.of("0x01|"), TestDb.column("select concat(value, '|', dpt) from knx_log where dst_addr = '1/0/9'"));
        JsonNode unknown = json(get("/api/ga/7/7/7"));
        assertTrue(unknown.get("name").isNull());
        assertEquals("0x01", unknown.get("formatted").stringValue());
    }

    @Test
    void retentionCleanup() throws Exception {
        TestDb.exec("insert into knx_log (ts, src_addr, dst_addr, dst_desc, dpt, value) values "
                + "(now() - interval 8 month, '1.1.99', '2/0/5', 'alt', '1.001', 'on'), "
                + "(now() - interval 1 month, '1.1.99', '2/0/5', 'neu', '1.001', 'on')");
        service.dbWriter().cleanupNow();
        for (int i = 0; i < 50 && TestDb.column("select dst_desc from knx_log where src_addr = '1.1.99'").size() > 1; i++) {
            Thread.sleep(100);
        }
        assertEquals(List.of("neu"), TestDb.column("select dst_desc from knx_log where src_addr = '1.1.99'"));
    }

    @Test
    void debugPageShowsTheStateAtTheStartOfTheRange() throws Exception {
        TestDb.exec("insert into knx_log (ts, src_addr, dst_addr, dst_desc, dpt, value, ev_type, asdu) values "
                + "('2026-11-20 01:30:00', '1.1.31', '2/0/2', 'x', '1.001', 'on', 'write', '01'), "
                + "('2026-11-20 03:00:00', '1.1.32', '2/0/2', 'x', '1.001', 'off', 'response', '00'), "
                + "('2026-11-20 05:00:00', '1.1.33', '2/0/2', 'x', '1.001', 'on', 'write', '01')");
        String page = get("/debug/ga/2/0/2?von=2026-11-20T02:00&bis=2026-11-20T04:00").body();
        assertTrue(page.contains("Letzter Wert vor 20.11.2026 02:00:00: <strong>on</strong> (20.11.2026 01:30:00, Schreiben von "), page);
        assertTrue(page.contains("20.11.2026 03:00:00"), page);
        assertTrue(page.contains("Antwort"), page);
        assertFalse(page.contains("20.11.2026 05:00:00"), page);
        assertTrue(page.contains("<p>1 Zeile.</p>"), page);

        String filtered = get("/debug/ga/2/0/2?geraet=1.1.33").body();
        assertTrue(filtered.contains("20.11.2026 05:00:00"));
        assertFalse(filtered.contains("20.11.2026 03:00:00"));
    }

    @Test
    void debugPagesSort() throws Exception {
        TestDb.exec("insert into knx_log (ts, src_addr, dst_addr, dst_desc, dpt, value, ev_type, asdu) values "
                + "('2026-11-21 01:00:00', '1.1.41', '5/0/0', 'x', '9.001', '9.5 °C', 'write', null), "
                + "('2026-11-21 02:00:00', '1.1.41', '5/0/0', 'x', '9.001', '21 °C', 'write', null), "
                + "('2026-11-21 03:00:00', '1.1.41', '5/0/0', 'x', '9.001', '10 °C', 'write', null), "
                + "('2026-11-21 04:00:00', '1.1.41', '1/0/10', 'x', '1.001', 'on', 'write', null), "
                + "('2026-11-21 05:00:00', '1.1.41', '1/0/2', 'x', '1.001', 'on', 'write', null)");
        String byValue = get("/debug/ga/5/0/0?geraet=1.1.41&sort=wert&richtung=auf").body();
        assertTrue(byValue.indexOf("9.5 °C") < byValue.indexOf("10 °C") && byValue.indexOf("10 °C") < byValue.indexOf("21 °C"), byValue);
        String byGa = get("/debug/geraet/1.1.41?sort=ga&richtung=auf").body();
        int a = byGa.indexOf(">1/0/2<");
        int b = byGa.indexOf(">1/0/10<");
        int c = byGa.indexOf(">5/0/0<");
        assertTrue(a > 0 && a < b && b < c, byGa);
        String devices = get("/geraete?tage=400").body();
        assertTrue(devices.contains("/debug/geraet/1.1.41"), devices);
    }

    @Test
    void pages() throws Exception {
        String overview = get("/").body();
        assertTrue(overview.contains("Küche"), overview);
        assertTrue(overview.contains("data-put=\"1/0/3\" data-value=\"1\""), overview);
        assertTrue(overview.contains("data-put=\"1/1/0\" data-input=\"in-1-1-0\""), overview);
        assertTrue(overview.contains("/static/app.js"), overview);
        assertFalse(overview.contains("Zimmer A"), overview);
        // "Bad" without a suffix and "Bad - Status" make a switch pair.
        assertTrue(overview.contains("data-put=\"1/0/5\" data-value=\"1\""), overview);
        // dimmer pairs: the number field sends to the "Dimmen absolut" address
        assertTrue(overview.contains("<th>Helligkeit</th><th>Dimmen</th>"), overview);
        assertTrue(overview.contains("data-put=\"1/1/3\" data-input=\"in-1-1-3\""), overview);
        assertTrue(overview.contains("data-put=\"1/1/5\" data-input=\"in-1-1-5\""), overview);
        assertTrue(overview.contains("data-ga=\"1/1/4\" data-show=\"formatted\""), overview);
        assertEquals(1, overview.split(">Wohnen</a>", -1).length - 1, "one row for switch and dimmer of the same light");

        String gas = get("/ga").body();
        assertTrue(gas.contains("Wohnen CO2"));
        assertTrue(gas.contains("href=\"/debug/ga/5/2/0\""));

        // without parameters (regression: NullPointerException for sort=null)
        HttpResponse<String> plain = get("/nicht-konform");
        assertEquals(200, plain.statusCode(), plain.body());
        assertTrue(plain.body().indexOf(">1/0/7<") < plain.body().indexOf(">5/6/2<"), "default sequence is by address");
        assertEquals(200, get("/nicht-konform?sort=name&richtung=ab").statusCode());
        String nc = get("/nicht-konform?sort=grund").body();
        assertTrue(nc.contains("Zimmer A - Schalten"));
        assertTrue(nc.contains("Name mehrfach in derselben Mittelgruppe"));
        assertTrue(nc.contains("26 von 40 Adressen, 5 Schalt-Paare, 2 Dimmer-Paare"), nc);

        String status = get("/status").body();
        assertTrue(status.contains("KNX verbunden"));
        assertTrue(status.contains("Test-Bus"));

        assertEquals(200, get("/static/app.js").statusCode());
        assertEquals(200, get("/static/style.css").statusCode());
        assertEquals(404, get("/gibt-es-nicht").statusCode());
        assertEquals(404, get("/debug/ga/1/0/x").statusCode());
    }

    @Test
    void oldSearchPageRedirects() throws Exception {
        HttpResponse<String> r = get("/search?dst_addr=1/0/2&src_addr=1.1.5");
        assertEquals(301, r.statusCode());
        assertEquals("/debug/ga/1/0/2?geraet=1.1.5", r.headers().firstValue("Location").orElse(""));
        r = get("/search?src_addr=1.1.5");
        assertEquals("/debug/geraet/1.1.5", r.headers().firstValue("Location").orElse(""));
        r = get("/search?dst_addr=%0d%0aX:1");
        assertEquals("/ga", r.headers().firstValue("Location").orElse(""));
    }

    @Test
    void htmlIsEscaped() throws Exception {
        String page = get("/debug/geraet/1.1.5?ga=%3Cscript%3E").body();
        assertFalse(page.contains("<script>"), page);
        assertTrue(page.contains("&lt;script&gt;"), page);
    }
}
