/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.log;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.time.ZoneId;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

class Rfc5424FormatterTest {

    private final Rfc5424Formatter f = new Rfc5424Formatter("knx-logger", "host1", "4711", ZoneId.of("Europe/Berlin"));

    private static LogRecord record(Level level, String msg) {
        LogRecord r = new LogRecord(level, msg);
        r.setLoggerName("de.mieslinger.myknxreader.db.DbWriter");
        r.setInstant(Instant.parse("2026-11-27T09:15:30.123456Z"));
        return r;
    }

    @Test
    void formatsTheHeaderOfRfc5424() {
        String line = f.format(record(Level.INFO, Kv.msg("The service is started.", "port", 8980)));
        assertEquals("<14>1 2026-11-27T10:15:30.123456+01:00 host1 knx-logger 4711 DbWriter - "
                + "msg=\"The service is started.\" port=8980\n", line);
    }

    @Test
    void mapsLevelsToSeverities() {
        assertEquals(3, Rfc5424Formatter.severity(Level.SEVERE));
        assertEquals(4, Rfc5424Formatter.severity(Level.WARNING));
        assertEquals(6, Rfc5424Formatter.severity(Level.INFO));
        assertEquals(7, Rfc5424Formatter.severity(Level.FINE));
        assertTrue(f.format(record(Level.WARNING, "x")).startsWith("<12>1 "));
        assertTrue(f.format(record(Level.SEVERE, "x")).startsWith("<11>1 "));
        assertTrue(f.format(record(Level.FINE, "x")).startsWith("<15>1 "));
    }

    @Test
    void wrapsAMessageWithoutPairs() {
        // Jetty and Calimero write plain text messages.
        String line = f.format(record(Level.INFO, "Started Server@1234 {STARTED}"));
        assertTrue(line.endsWith(" - msg=\"Started Server@1234 {STARTED}\"\n"), line);
    }

    @Test
    void keepsAnExceptionOnOneLine() {
        LogRecord r = record(Level.WARNING, Kv.msg("The write failed."));
        r.setThrown(new IllegalStateException("broken\nline"));
        String line = f.format(r);
        assertEquals(1, line.split("\n", -1).length - 1, line);
        assertTrue(line.contains(" exception=\"java.lang.IllegalStateException: broken\\nline\""), line);
        assertTrue(line.contains(" stack=\""), line);
    }

    @Test
    void timestampHasTheFormatOfRfc3339() {
        Pattern p = Pattern.compile("<\\d+>1 \\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}\\.\\d{6}([+-]\\d{2}:\\d{2}|Z) .*", Pattern.DOTALL);
        assertTrue(p.matcher(new Rfc5424Formatter("x").format(record(Level.INFO, "x"))).matches());
    }

    @Test
    void headerFieldsHaveNoSpaces() {
        Rfc5424Formatter g = new Rfc5424Formatter("knx logger", "", null, ZoneId.of("UTC"));
        String line = g.format(record(Level.INFO, "x"));
        assertTrue(line.startsWith("<14>1 2026-11-27T09:15:30.123456Z - knxlogger - DbWriter - "), line);
    }

    @Test
    void msgIdOfALoggerThatIsNotAClass() {
        LogRecord r = record(Level.INFO, "x");
        r.setLoggerName("224.0.23.12:3671");
        assertTrue(f.format(r).contains(" 4711 224.0.23.12:3671 - "), f.format(r));
    }

    @Test
    void quotesValuesOnlyIfNecessary() {
        assertEquals("msg=\"a\" ga=1/0/9 name=\"Flur oben\" empty=\"\" nil=\"\" q=\"a\\\"b\" eq=\"a=b\"",
                Kv.msg("a", "ga", "1/0/9", "name", "Flur oben", "empty", "", "nil", null, "q", "a\"b", "eq", "a=b"));
        assertTrue(Kv.isKv(Kv.msg("x")));
        assertFalse(Kv.isKv("x"));
        assertTrue(Kv.msg("x", "odd").endsWith(" kv_error=odd_argument_count"));
    }
}
