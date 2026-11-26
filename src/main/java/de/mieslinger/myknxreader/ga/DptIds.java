/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.ga;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Changes datapoint types from the ETS notation to the KNX notation.
 * <p>
 * ETS: "DPST-9-8" (main number and subtype), "DPT-9" (main number only).
 * KNX and Calimero: "9.008".
 */
public final class DptIds {

    private static final Pattern DPST = Pattern.compile("DPST-(\\d+)-(\\d+)");
    private static final Pattern DPT = Pattern.compile("DPT-(\\d+)");
    private static final Pattern KNX = Pattern.compile("(\\d+)\\.(\\d+)");

    private DptIds() {
    }

    /**
     * The result of a conversion.
     *
     * @param id the datapoint type in KNX notation, for example "9.008"
     * @param subtypeKnown false if the ETS text has no subtype. Then the id
     * contains the subtype 001.
     */
    public record Parsed(String id, boolean subtypeKnown) {

    }

    /**
     * Changes the ETS text. ETS can write more than one type, with a comma
     * between the types. This method uses the first type.
     *
     * @param ets the text from the ETS export, can be null or empty
     * @return the result, or null if the text is empty or has an unknown
     * format
     */
    public static Parsed fromEts(String ets) {
        if (ets == null) {
            return null;
        }
        String s = ets.trim();
        int comma = s.indexOf(',');
        if (comma >= 0) {
            s = s.substring(0, comma).trim();
        }
        Matcher m = DPST.matcher(s);
        if (m.matches()) {
            return new Parsed(format(m.group(1), m.group(2)), true);
        }
        m = DPT.matcher(s);
        if (m.matches()) {
            // Same as version 1.x: use subtype 001 if ETS has no subtype.
            return new Parsed(format(m.group(1), "1"), false);
        }
        return null;
    }

    /**
     * Makes a KNX datapoint type from a text such as "9.8", "9.008" or
     * "DPST-9-8".
     *
     * @param text the text
     * @return the datapoint type, for example "9.008", or null if the format
     * is unknown
     */
    public static String normalize(String text) {
        if (text == null) {
            return null;
        }
        String s = text.trim();
        Matcher m = KNX.matcher(s);
        if (m.matches()) {
            return format(m.group(1), m.group(2));
        }
        Parsed p = fromEts(s);
        return p == null ? null : p.id();
    }

    /**
     * @param dptId the datapoint type in KNX notation, for example "9.008"
     * @return the main number, for example 9
     */
    public static int mainNumber(String dptId) {
        int dot = dptId.indexOf('.');
        return Integer.parseInt(dot < 0 ? dptId : dptId.substring(0, dot));
    }

    private static String format(String main, String sub) {
        return String.format("%d.%03d", Integer.parseInt(main), Integer.parseInt(sub));
    }
}
