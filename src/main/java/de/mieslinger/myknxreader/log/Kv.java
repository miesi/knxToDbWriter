/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.log;

/**
 * Makes log messages that contain key=value pairs.
 * <p>
 * Each message starts with msg="text". The other pairs follow. Example:
 * {@code msg="Connected to the database." url=jdbc:mariadb://localhost/knx}
 * <p>
 * A value gets quotation marks when it contains a space, a quotation mark, an
 * equal sign or a control character. A backslash and a quotation mark in a
 * value get a backslash in
 * front of them.
 */
public final class Kv {

    private static final String MSG_PREFIX = "msg=\"";

    private Kv() {
    }

    /**
     * Makes a log message.
     *
     * @param text the text of the message (STE English)
     * @param pairs keys and values, in this sequence: key1, value1, key2,
     * value2
     * @return the message with key=value pairs
     */
    public static String msg(String text, Object... pairs) {
        StringBuilder sb = new StringBuilder(64);
        sb.append("msg=").append(quote(text));
        int i = 0;
        for (; i + 1 < pairs.length; i += 2) {
            sb.append(' ').append(pairs[i]).append('=').append(value(pairs[i + 1]));
        }
        if (i < pairs.length) {
            // An odd number of arguments is a programming error. Do not throw
            // an exception in the log path, show the problem in the line.
            sb.append(" kv_error=odd_argument_count");
        }
        return sb.toString();
    }

    /**
     * Tells if a message has the format of {@link #msg(String, Object...)}.
     *
     * @param message the message
     * @return true if the message starts with msg="
     */
    public static boolean isKv(String message) {
        return message != null && message.startsWith(MSG_PREFIX);
    }

    /**
     * Gives the value for a key=value pair. Adds quotation marks only if necessary.
     *
     * @param v the value, can be null
     * @return the value as text
     */
    public static String value(Object v) {
        if (v == null) {
            return "\"\"";
        }
        String s = v.toString();
        if (s.isEmpty()) {
            return "\"\"";
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == ' ' || c == '"' || c == '=' || c == '\\' || c < 0x20 || c == 0x7f) {
                return quote(s);
            }
        }
        return s;
    }

    /**
     * Puts quotation marks around a text. Changes control characters to escape
     * sequences. Thus the result is always on one line.
     *
     * @param s the text, can be null
     * @return the text in quotation marks
     */
    public static String quote(String s) {
        if (s == null) {
            return "\"\"";
        }
        StringBuilder sb = new StringBuilder(s.length() + 2);
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' ->
                    sb.append("\\\"");
                case '\\' ->
                    sb.append("\\\\");
                case '\n' ->
                    sb.append("\\n");
                case '\r' ->
                    sb.append("\\r");
                case '\t' ->
                    sb.append("\\t");
                default -> {
                    if (c < 0x20 || c == 0x7f) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
        return sb.toString();
    }
}
