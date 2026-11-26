/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.web;

import de.mieslinger.myknxreader.ga.GaEntry;
import de.mieslinger.myknxreader.knx.DecodedValue;
import de.mieslinger.myknxreader.knx.Telegram;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import tools.jackson.core.StreamWriteFeature;
import tools.jackson.databind.json.JsonMapper;
import tuwien.auto.calimero.GroupAddress;

/**
 * Makes the JSON objects of the REST API and of the live events.
 */
public final class Json {

    /** The JSON mapper. A number with decimals is written without exponent. */
    public static final JsonMapper MAPPER = JsonMapper.builder()
            .enable(StreamWriteFeature.WRITE_BIGDECIMAL_AS_PLAIN)
            .build();

    private Json() {
    }

    /**
     * Makes the JSON object of a group address. Example:
     * <pre>
     * {"groupAddress":"5/2/0","name":"Wohnen CO2","mainGroup":"Sensorwerte",
     *  "middleGroup":"CO2","description":"","dpt":"9.008","formatted":"781 ppm",
     *  "value":781,"asdu":"34c5","timestamp":"2026-11-27T10:15:30.123+01:00",
     *  "source":"1.1.23","type":"write"}
     * </pre> Without a received value, the value fields are null.
     *
     * @param ga the group address
     * @param entry the entry from the ETS export or null
     * @param last the last telegram with a value or null
     * @param zone the time zone of the timestamp
     * @return the fields in a fixed sequence
     */
    public static Map<String, Object> groupAddress(GroupAddress ga, GaEntry entry, Telegram last, ZoneId zone) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("groupAddress", ga.toString());
        m.put("name", entry == null ? null : entry.name());
        m.put("mainGroup", entry == null ? null : entry.mainGroup());
        m.put("middleGroup", entry == null ? null : entry.middleGroup());
        m.put("description", entry == null ? null : entry.description());
        m.put("dpt", entry == null ? null : entry.dptId());
        DecodedValue v = last == null ? null : last.value();
        m.put("formatted", v == null ? null : v.formatted());
        m.put("value", v == null ? null : v.value());
        m.put("asdu", v == null ? null : v.asdu());
        m.put("timestamp", last == null ? null : timestamp(last.timestamp(), zone));
        m.put("source", last == null ? null : last.source().toString());
        m.put("type", last == null ? null : last.type().dbName());
        return m;
    }

    /**
     * @param error the German error text
     * @return the JSON object {"error": "..."}
     */
    public static Map<String, Object> error(String error) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("error", error);
        return m;
    }

    /**
     * @param ts the time
     * @param zone the time zone
     * @return ISO 8601 with milliseconds and offset, for example
     * "2026-11-27T10:15:30.123+01:00"
     */
    public static String timestamp(Instant ts, ZoneId zone) {
        return DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ts.truncatedTo(ChronoUnit.MILLIS).atZone(zone));
    }

    /**
     * @param o the object
     * @return the JSON text
     */
    public static String write(Object o) {
        return MAPPER.writeValueAsString(o);
    }
}
