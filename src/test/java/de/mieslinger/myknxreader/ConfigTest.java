/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sampullara.cli.Args;
import java.util.List;
import org.junit.jupiter.api.Test;

class ConfigTest {

    private static Config parse(String... args) {
        Config c = new Config();
        Args.parse(c, args);
        return c;
    }

    @Test
    void defaults() {
        Config c = parse();
        assertEquals(List.of("0.0.0.0"), c.bindAddresses());
        assertEquals(60, c.dbWaitSeconds);
        assertFalse(c.tlsEnabled());
    }

    @Test
    void moreThanOneBindAddress() {
        Config c = parse("-hb", "10.2.215.25, 2001:470:1f0b:10cc::23:12");
        assertEquals(List.of("10.2.215.25", "2001:470:1f0b:10cc::23:12"), c.bindAddresses());
    }

    @Test
    void emptyBindAddressIsAnError() {
        assertThrows(IllegalArgumentException.class, () -> parse("-hb", "10.2.215.25,,").bindAddresses());
    }

    @Test
    void tlsNeedsCertificateAndKey() {
        assertTrue(parse("-tc", "a.pem", "-tk", "b.pem").tlsEnabled());
        assertThrows(IllegalArgumentException.class, () -> parse("-tc", "a.pem").tlsEnabled());
        assertThrows(IllegalArgumentException.class, () -> parse("-tk", "b.pem").tlsEnabled());
    }

    @Test
    void dbWait() {
        assertEquals(0, parse("-dw", "0").dbWaitSeconds);
    }
}
