/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.web;

import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import tuwien.auto.calimero.GroupAddress;
import tuwien.auto.calimero.IndividualAddress;

/**
 * Reads addresses from URL paths and URL parameters. Only the 3-level
 * notation is permitted. Calimero accepts more formats, which is not
 * necessary here.
 */
public final class Addresses {

    private static final Pattern GA = Pattern.compile("(\\d{1,2})/(\\d{1,2})/(\\d{1,3})");
    private static final Pattern IA = Pattern.compile("(\\d{1,2})\\.(\\d{1,2})\\.(\\d{1,3})");

    private Addresses() {
    }

    /**
     * @param s a text such as "1/0/9"
     * @return the group address, or empty if the text has a different format
     * or the numbers are out of range
     */
    public static Optional<GroupAddress> groupAddress(String s) {
        if (s == null) {
            return Optional.empty();
        }
        Matcher m = GA.matcher(s.trim());
        if (!m.matches()) {
            return Optional.empty();
        }
        int main = Integer.parseInt(m.group(1));
        int middle = Integer.parseInt(m.group(2));
        int sub = Integer.parseInt(m.group(3));
        if (main > 31 || middle > 7 || sub > 255) {
            return Optional.empty();
        }
        return Optional.of(new GroupAddress(main, middle, sub));
    }

    /**
     * @param s a text such as "1.1.23"
     * @return the individual address, or empty if the text has a different
     * format or the numbers are out of range
     */
    public static Optional<IndividualAddress> individualAddress(String s) {
        if (s == null) {
            return Optional.empty();
        }
        Matcher m = IA.matcher(s.trim());
        if (!m.matches()) {
            return Optional.empty();
        }
        int area = Integer.parseInt(m.group(1));
        int line = Integer.parseInt(m.group(2));
        int device = Integer.parseInt(m.group(3));
        if (area > 15 || line > 15 || device > 255) {
            return Optional.empty();
        }
        return Optional.of(new IndividualAddress(area, line, device));
    }
}
