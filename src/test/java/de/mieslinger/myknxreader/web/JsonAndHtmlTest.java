/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.web;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import de.mieslinger.myknxreader.TestData;
import de.mieslinger.myknxreader.ga.GaCatalog;
import de.mieslinger.myknxreader.ga.GaEntry;
import de.mieslinger.myknxreader.knx.Telegram;
import de.mieslinger.myknxreader.knx.TelegramType;
import java.time.Instant;
import java.time.ZoneId;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;
import tuwien.auto.calimero.GroupAddress;
import tuwien.auto.calimero.IndividualAddress;

class JsonAndHtmlTest {

    private final GaCatalog catalog = TestData.catalog();
    private final ZoneId zone = ZoneId.of("Europe/Berlin");

    @Test
    void groupAddressJsonHasAllFieldsInAFixedSequence() {
        GroupAddress ga = new GroupAddress(5, 2, 0);
        GaEntry e = catalog.get(ga).orElseThrow();
        Telegram t = Telegram.of(TelegramType.WRITE, new IndividualAddress(1, 1, 23), ga,
                HexFormat.of().parseHex("34c4"), catalog, false);
        t = new Telegram(Instant.parse("2026-11-27T09:15:30.123456Z"), t.type(), t.source(), ga, e, t.value(), false);
        String json = Json.write(Json.groupAddress(ga, e, t, zone));
        assertEquals("{\"groupAddress\":\"5/2/0\",\"name\":\"Wohnen CO2\",\"mainGroup\":\"Sensorwerte\","
                + "\"middleGroup\":\"CO2/VOC\",\"description\":\"\",\"dpt\":\"9.008\",\"formatted\":\"780.8 ppm\","
                + "\"value\":780.8,\"asdu\":\"34c4\",\"timestamp\":\"2026-11-27T10:15:30.123+01:00\","
                + "\"source\":\"1.1.23\",\"type\":\"write\"}", json);
    }

    @Test
    void integerValueHasNoDecimals() {
        GroupAddress ga = new GroupAddress(1, 0, 2);
        Telegram t = Telegram.of(TelegramType.RESPONSE, new IndividualAddress(1, 1, 5), ga, new byte[]{1}, catalog, false);
        String json = Json.write(Json.groupAddress(ga, t.entry(), t, zone));
        assertTrue(json.contains("\"value\":1,"), json);
        assertTrue(json.contains("\"formatted\":\"on\""), json);
        assertTrue(json.contains("\"type\":\"response\""), json);
    }

    @Test
    void withoutValueTheValueFieldsAreNull() {
        GroupAddress ga = new GroupAddress(1, 0, 1);
        String json = Json.write(Json.groupAddress(ga, catalog.get(ga).orElseThrow(), null, zone));
        assertTrue(json.contains("\"formatted\":null,\"value\":null,\"asdu\":null,\"timestamp\":null"), json);
    }

    @Test
    void readsAddresses() {
        assertEquals("1/0/9", Addresses.groupAddress("1/0/9").orElseThrow().toString());
        assertTrue(Addresses.groupAddress("32/0/0").isEmpty());
        assertTrue(Addresses.groupAddress("1/8/0").isEmpty());
        assertTrue(Addresses.groupAddress("1/0/256").isEmpty());
        assertTrue(Addresses.groupAddress("1/0").isEmpty());
        assertTrue(Addresses.groupAddress("1/0/9'--").isEmpty());
        assertEquals("1.1.23", Addresses.individualAddress("1.1.23").orElseThrow().toString());
        assertTrue(Addresses.individualAddress("16.1.1").isEmpty());
        assertTrue(Addresses.individualAddress("1/1/1").isEmpty());
    }

    @Test
    void escapesHtml() {
        assertEquals("&lt;script&gt;&amp;&quot;&#39;", Html.esc("<script>&\"'"));
        assertEquals("", Html.esc(null));
    }

    @Test
    void sortHeaderChangesTheDirection() {
        String active = Html.sortHeader("Zeit", "zeit", "zeit", false, "/x?");
        assertTrue(active.contains("class=\"desc\""), active);
        assertTrue(active.contains("sort=zeit&amp;richtung=auf"), active);
        String other = Html.sortHeader("Wert", "wert", "zeit", false, "/x?");
        assertTrue(other.contains("richtung=auf"), other);
        assertTrue(!other.contains("class="), other);
    }
}
