/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import de.mieslinger.myknxreader.web.Json;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/**
 * The start of version 2 on a database of version 1.x: the service adds the
 * new columns and indexes, and fills the value cache from the old rows.
 */
class StartupIT {

    @TempDir
    Path tmp;

    @Test
    void updatesTheTableOfVersion1AndFillsTheCache() throws Exception {
        TestDb.reset();
        // The table of version 1.x (DbWriter.checkAndCreateLogTable)
        TestDb.exec("create table knx_log ("
                + "ts timestamp(6) NOT NULL DEFAULT current_timestamp(6),"
                + "src_addr varchar(16) not null,"
                + "dst_addr varchar(16) not null,"
                + "dst_desc varchar(400),"
                + "dpt varchar(10) not null,"
                + "value varchar(40) not null,"
                + "key (ts), key (src_addr), key (dst_addr))",
                "create table data_5_0_0_9_001 (ts timestamp(6) NOT NULL DEFAULT current_timestamp(6), value double not null, primary key (ts))",
                "insert into knx_log (ts, src_addr, dst_addr, dst_desc, dpt, value) values "
                + "(now() - interval 2 day, '1.1.5', '1/0/2', 'x', '1.001', 'off'),"
                + "(now() - interval 1 day, '1.1.5', '1/0/2', 'x', '1.001', 'on'),"
                + "(now() - interval 1 day, '1.1.6', '5/0/0', 'x', '9.001', '21.48 °C'),"
                + "(now() - interval 1 day, '1.1.6', '5/2/0', 'x', '9.008', '249.92000000000002 ppm'),"
                + "(now() - interval 1 day, '1.1.6', '5/6/0', 'x', '10.001', '12:5:0')");

        FakeBus bus = new FakeBus();
        try (KnxLoggerService s = KnxLoggerService.start(ServiceIT.config(tmp), bus, () -> {
        })) {
            List<String> columns = TestDb.column("select column_name from information_schema.columns "
                    + "where table_schema = database() and table_name = 'knx_log' order by ordinal_position");
            assertEquals(List.of("ts", "src_addr", "dst_addr", "dst_desc", "dpt", "value", "ev_type", "asdu"), columns);
            List<String> indexes = TestDb.column("select distinct index_name from information_schema.statistics "
                    + "where table_schema = database() and table_name = 'knx_log' order by index_name");
            assertTrue(indexes.containsAll(List.of("dst_ts", "src_ts", "ts", "src_addr", "dst_addr")), indexes.toString());

            HttpClient http = HttpClient.newHttpClient();
            String base = "http://127.0.0.1:" + s.httpPort();
            JsonNode light = Json.MAPPER.readTree(http.send(HttpRequest.newBuilder(URI.create(base + "/api/ga/1/0/2")).build(),
                    HttpResponse.BodyHandlers.ofString()).body());
            assertEquals(1, light.get("value").intValue(), light.toString());
            assertEquals("01", light.get("asdu").stringValue());
            assertEquals("1.1.5", light.get("source").stringValue());

            JsonNode temp = Json.MAPPER.readTree(http.send(HttpRequest.newBuilder(URI.create(base + "/api/ga/5/0/0")).build(),
                    HttpResponse.BodyHandlers.ofString()).body());
            assertEquals("21.48 °C", temp.get("formatted").stringValue(), temp.toString());

            JsonNode co2 = Json.MAPPER.readTree(http.send(HttpRequest.newBuilder(URI.create(base + "/api/ga/5/2/0")).build(),
                    HttpResponse.BodyHandlers.ofString()).body());
            assertEquals("249.92 ppm", co2.get("formatted").stringValue(), co2.toString());

            // The old time format of version 1.x is not readable. The cache
            // stays empty for this address.
            JsonNode time = Json.MAPPER.readTree(http.send(HttpRequest.newBuilder(URI.create(base + "/api/ga/5/6/0")).build(),
                    HttpResponse.BodyHandlers.ofString()).body());
            assertTrue(time.get("value").isNull(), time.toString());
        }

        // A second start finds the updated table and changes nothing.
        try (KnxLoggerService s = KnxLoggerService.start(ServiceIT.config(tmp), new FakeBus(), () -> {
        })) {
            assertEquals(8, TestDb.column("select column_name from information_schema.columns "
                    + "where table_schema = database() and table_name = 'knx_log'").size());
        }
    }

    @Test
    void makesTheTableOnAnEmptyDatabase() throws Exception {
        TestDb.reset();
        try (KnxLoggerService s = KnxLoggerService.start(ServiceIT.config(tmp), new FakeBus(), () -> {
        })) {
            assertEquals(List.of("knx_log"), TestDb.column("select table_name from information_schema.tables where table_schema = database()"));
            assertEquals(0, s.context().cache().size());
        }
    }
}
