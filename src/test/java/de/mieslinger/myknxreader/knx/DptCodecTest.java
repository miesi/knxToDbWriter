/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.knx;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.Test;

class DptCodecTest {

    private static byte[] hex(String s) {
        return HexFormat.of().parseHex(s);
    }

    /**
     * Expected values: formatted text, value (as text) and ASDU. The values
     * come from the KNX encoding, for example 9.008 0x34e2: exponent 6,
     * mantissa 1250, 0.01 * 1250 * 2^6 = 800 ppm.
     */
    @ParameterizedTest(name = "{0} {1}")
    @CsvSource(delimiter = '|', value = {
        "1.001 | 01       | on          | 1",
        "1.001 | 00       | off         | 0",
        "1.008 | 01       | down        | 1",
        "1.011 | 01       | active      | 1",
        "5.001 | 3b       | 23.1 %      | 23.1",
        "5.001 | ff       | 100 %       | 100",
        "5.010 | 17       | 23 counter pulses | 23",
        "6.001 | f0       | -16 %       | -16",
        "7.600 | 0fa0     | 4000 K      | 4000",
        "8.001 | ff00     | -256 pulses | -256",
        "9.001 | 0c1a     | 21 °C       | 21",
        "9.001 | 0c33     | 21.5 °C     | 21.5",
        "9.001 | 8a24     | -30 °C      | -30",
        "9.008 | 34e2     | 800 ppm     | 800",
        "9.008 | 34c4     | 780.8 ppm   | 780.8",
        "9.008 | 2b0d     | 249.92 ppm  | 249.92",
        "12.001 | ffffffff | 4294967295 counter pulses | 4294967295",
        "13.010 | 000004d2 | 1234 Wh    | 1234",
        "14.056 | 447a0000 | 1000 W     | 1000",
        "14.019 | 3fc00000 | 1.5 A      | 1.5",
        "17.001 | 05       | 5           | 5",
    })
    void decodesNumericTypes(String dpt, String asdu, String formatted, String value) {
        DecodedValue v = DptCodec.decode(dpt, true, hex(asdu));
        assertEquals(dpt, v.dpt());
        assertEquals(formatted, v.formatted());
        assertEquals(new BigDecimal(value), new BigDecimal(v.value().toString()));
        assertEquals(asdu, v.asdu());
        assertTrue(v.isNumeric());
    }

    @Test
    void integerValuesAreLong() {
        assertEquals(800L, DptCodec.decode("9.008", true, hex("34e2")).value());
        assertEquals(1L, DptCodec.decode("1.001", true, hex("01")).value());
    }

    @Test
    void textTypesHaveTheSameTextInValueAndFormatted() {
        byte[] text = Arrays.copyOf("Hallo Welt".getBytes(StandardCharsets.ISO_8859_1), 14);
        DecodedValue v = DptCodec.decode("16.000", true, text);
        assertEquals("Hallo Welt", v.formatted());
        assertEquals("Hallo Welt", v.value());

        DecodedValue date = DptCodec.decode("11.001", true, hex("1b0b1a"));
        assertEquals("2026-11-27", date.formatted());
        assertEquals("2026-11-27", date.value());

        DecodedValue dim = DptCodec.decode("3.007", true, hex("0b"));
        assertEquals("increase 3 steps", dim.formatted());
        assertEquals(dim.formatted(), dim.value());
    }

    @Test
    void withoutSubtypeTheFormattedValueHasNoUnit() {
        assertEquals("21.5", DptCodec.decode("9.001", false, hex("0c33")).formatted());
    }

    @Test
    void wrongDataLengthGivesHex() {
        DecodedValue v = DptCodec.decode("9.001", true, hex("01"));
        assertEquals("0x01", v.formatted());
        assertEquals("0x01", v.value());
        assertEquals("01", v.asdu());
    }

    @Test
    void unknownDptGivesHex() {
        DecodedValue v = DptCodec.decode((de.mieslinger.myknxreader.ga.GaEntry) null, hex("0c1a"));
        assertNull(v.dpt());
        assertEquals("0x0c1a", v.formatted());
    }

    @Test
    void encodesBooleans() throws Exception {
        for (Object on : new Object[]{1, 1L, true, "1", "ein", "on", "true", "EIN"}) {
            assertEquals("01", DptCodec.hex(DptCodec.encode("1.001", on).getData()), "value " + on);
        }
        for (Object off : new Object[]{0, false, "0", "aus", "off"}) {
            assertEquals("00", DptCodec.hex(DptCodec.encode("1.001", off).getData()), "value " + off);
        }
        assertEquals("00", DptCodec.hex(DptCodec.encode("1.008", "up").getData()));
        assertThrows(ValueException.class, () -> DptCodec.encode("1.001", 2));
        assertThrows(ValueException.class, () -> DptCodec.encode("1.001", "vielleicht"));
    }

    @Test
    void encodesNumbers() throws Exception {
        assertEquals("3b", DptCodec.hex(DptCodec.encode("5.001", 23).getData()));
        assertEquals("3b", DptCodec.hex(DptCodec.encode("5.001", "23").getData()));
        assertEquals("0c33", DptCodec.hex(DptCodec.encode("9.001", new BigDecimal("21.5")).getData()));
        assertEquals("0c33", DptCodec.hex(DptCodec.encodeText("9.001", "21,5").getData()));
        assertEquals("03", DptCodec.hex(DptCodec.encode("17.001", 3).getData()));
    }

    @Test
    void rejectsValuesOutOfRange() {
        ValueException e = assertThrows(ValueException.class, () -> DptCodec.encode("5.001", 300));
        assertTrue(e.getMessage().contains("5.001"), e.getMessage());
        assertThrows(ValueException.class, () -> DptCodec.encode("5.001", -1));
        assertThrows(ValueException.class, () -> DptCodec.encode("5.001", true));
        assertThrows(ValueException.class, () -> DptCodec.encode("16.000", "Dieser Text ist zu lang"));
        assertThrows(ValueException.class, () -> DptCodec.encode("5.001", null));
    }

    @Test
    void encodesText() throws Exception {
        assertEquals("48616c6c6f000000000000000000", DptCodec.hex(DptCodec.encode("16.000", "Hallo").getData()));
    }

    @Test
    void readsStoredTextOfVersion1() {
        assertEquals("21.5 °C", DptCodec.fromStoredText("9.001", true, "21.5 °C").orElseThrow().formatted());
        assertEquals(1L, DptCodec.fromStoredText("1.001", true, "on").orElseThrow().value());
        assertTrue(DptCodec.fromStoredText("9.001", true, "kaputt").isEmpty());
        assertTrue(DptCodec.fromStoredText("9.001", true, "").isEmpty());
    }

    @Test
    void parsesNumbers() {
        assertEquals(21.5, DptCodec.parseNumber("21,5"));
        assertEquals(-3.0, DptCodec.parseNumber("-3"));
        assertNull(DptCodec.parseNumber("1e5"));
        assertNull(DptCodec.parseNumber("ein"));
    }
}
