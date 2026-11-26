/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.log;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetAddress;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.logging.Formatter;
import java.util.logging.Level;
import java.util.logging.LogRecord;

/**
 * Formats a log record as one syslog line in the format of RFC 5424.
 * <p>
 * Format: {@code <PRI>1 TIMESTAMP HOSTNAME APP-NAME PROCID MSGID - MSG}
 * <p>
 * The STRUCTURED-DATA field is always "-" (NILVALUE). The MSG field contains
 * key=value pairs (see {@link Kv}). A message without pairs gets the format
 * msg="text". An exception adds the keys "exception" and "stack". The stack
 * trace stays on the same line, so that one record is always one line.
 */
public final class Rfc5424Formatter extends Formatter {

    /** Facility 1 = user-level messages (RFC 5424, table 1). */
    private static final int FACILITY_USER = 1;
    /** RFC 5424 permits a maximum of 6 digits for the fraction of a second. */
    private static final DateTimeFormatter TIMESTAMP
            = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX");
    /** Maximum length of the "stack" value. */
    private static final int MAX_STACK_CHARS = 4000;

    private final String appName;
    private final String hostname;
    private final String procId;
    private final ZoneId zone;

    /**
     * Makes a formatter with the APP-NAME "knx-logger". java.util.logging
     * uses this constructor for the property
     * java.util.logging.ConsoleHandler.formatter (tests).
     */
    public Rfc5424Formatter() {
        this("knx-logger");
    }

    /**
     * Makes a formatter for this process on this host.
     *
     * @param appName the APP-NAME field, for example "knx-logger"
     */
    public Rfc5424Formatter(String appName) {
        this(appName, localHostname(), Long.toString(ProcessHandle.current().pid()), ZoneId.systemDefault());
    }

    /**
     * Makes a formatter with fixed header values. The tests use this
     * constructor.
     *
     * @param appName the APP-NAME field
     * @param hostname the HOSTNAME field
     * @param procId the PROCID field
     * @param zone the time zone for the TIMESTAMP field
     */
    public Rfc5424Formatter(String appName, String hostname, String procId, ZoneId zone) {
        this.appName = token(appName, 48);
        this.hostname = token(hostname, 255);
        this.procId = token(procId, 128);
        this.zone = zone;
    }

    @Override
    public String format(LogRecord r) {
        StringBuilder sb = new StringBuilder(256);
        sb.append('<').append(FACILITY_USER * 8 + severity(r.getLevel())).append(">1 ");
        sb.append(TIMESTAMP.format(r.getInstant().atZone(zone))).append(' ');
        sb.append(hostname).append(' ');
        sb.append(appName).append(' ');
        sb.append(procId).append(' ');
        sb.append(msgId(r.getLoggerName())).append(' ');
        sb.append("- ");
        String message = formatMessage(r);
        if (Kv.isKv(message)) {
            sb.append(message);
        } else {
            sb.append("msg=").append(Kv.quote(message));
        }
        Throwable t = r.getThrown();
        if (t != null) {
            sb.append(" exception=").append(Kv.quote(t.toString()));
            sb.append(" stack=").append(Kv.quote(stack(t)));
        }
        sb.append('\n');
        return sb.toString();
    }

    /**
     * Converts a java.util.logging level to a syslog severity (RFC 5424, table
     * 2).
     *
     * @param level the level
     * @return 3 (error), 4 (warning), 6 (informational) or 7 (debug)
     */
    static int severity(Level level) {
        int v = level.intValue();
        if (v >= Level.SEVERE.intValue()) {
            return 3;
        }
        if (v >= Level.WARNING.intValue()) {
            return 4;
        }
        if (v >= Level.CONFIG.intValue()) {
            return 6;
        }
        return 7;
    }

    /**
     * Makes the MSGID field from the logger name: the simple class name, a
     * maximum of 32 printable ASCII characters (RFC 5424, section 6.2.7).
     */
    private static String msgId(String loggerName) {
        if (loggerName == null || loggerName.isEmpty()) {
            return "-";
        }
        // A class name gives the simple name. Other names (Calimero uses
        // "224.0.23.12:3671") stay as they are.
        String s = loggerName.matches("[\\w$]+(\\.[\\w$]+)*")
                ? loggerName.substring(loggerName.lastIndexOf('.') + 1) : loggerName;
        return token(s, 32);
    }

    /**
     * Makes a header field: printable ASCII only, no space, maximum length.
     * An empty field becomes "-" (NILVALUE).
     */
    private static String token(String s, int maxLength) {
        if (s == null) {
            return "-";
        }
        StringBuilder sb = new StringBuilder(Math.min(s.length(), maxLength));
        for (int i = 0; i < s.length() && sb.length() < maxLength; i++) {
            char c = s.charAt(i);
            if (c > 32 && c < 127) {
                sb.append(c);
            }
        }
        return sb.length() == 0 ? "-" : sb.toString();
    }

    private static String stack(Throwable t) {
        StringWriter sw = new StringWriter();
        t.printStackTrace(new PrintWriter(sw));
        String s = sw.toString().replace("\r", "").replace("\n\t", " | ").replace("\n", " | ").trim();
        if (s.length() > MAX_STACK_CHARS) {
            s = s.substring(0, MAX_STACK_CHARS) + " | ...";
        }
        return s;
    }

    private static String localHostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "-";
        }
    }
}
