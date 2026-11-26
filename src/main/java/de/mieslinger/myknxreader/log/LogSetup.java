/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.log;

import java.io.PrintStream;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/**
 * Configures java.util.logging. slf4j sends all log records to
 * java.util.logging (slf4j-jdk14). This class writes them in the format of
 * RFC 5424.
 */
public final class LogSetup {

    /**
     * java.util.logging keeps only weak references to loggers. These strong
     * references keep the configured levels.
     */
    private static Logger rootLogger;
    private static Logger ownLogger;

    private LogSetup() {
    }

    /**
     * Configures the logging for the service: all records to stdout, level
     * INFO. systemd and SMF write stdout to their log.
     *
     * @param appName the APP-NAME field of RFC 5424
     * @param debug true sets the level of the own classes to FINE (slf4j
     * debug)
     */
    public static void forService(String appName, boolean debug) {
        configure(appName, System.out, Level.INFO, debug);
    }

    /**
     * Configures the logging for a command line tool: records to stderr,
     * level WARNING. stdout stays free for the result of the tool.
     *
     * @param appName the APP-NAME field of RFC 5424
     * @param debug true sets the level of the own classes to FINE
     */
    public static void forCommandLine(String appName, boolean debug) {
        configure(appName, System.err, Level.WARNING, debug);
    }

    private static synchronized void configure(String appName, PrintStream out, Level level, boolean debug) {
        rootLogger = Logger.getLogger("");
        for (Handler h : rootLogger.getHandlers()) {
            rootLogger.removeHandler(h);
        }
        Handler handler = new StreamLineHandler(out);
        handler.setFormatter(new Rfc5424Formatter(appName));
        handler.setLevel(Level.ALL);
        rootLogger.addHandler(handler);
        rootLogger.setLevel(level);
        ownLogger = Logger.getLogger("de.mieslinger");
        ownLogger.setLevel(debug ? Level.FINE : null);
    }

    /**
     * Writes each record as one line and flushes the stream after each line.
     * The JDK ConsoleHandler always uses stderr, and the StreamHandler keeps
     * the lines in a buffer.
     */
    private static final class StreamLineHandler extends Handler {

        private final PrintStream out;

        StreamLineHandler(PrintStream out) {
            this.out = out;
        }

        @Override
        public void publish(LogRecord r) {
            if (!isLoggable(r)) {
                return;
            }
            String line;
            try {
                line = getFormatter().format(r);
            } catch (RuntimeException e) {
                line = "<11>1 - - - - - msg=\"The log formatter failed.\"\n";
            }
            synchronized (out) {
                out.print(line);
                out.flush();
            }
        }

        @Override
        public void flush() {
            out.flush();
        }

        @Override
        public void close() {
            out.flush();
        }
    }
}
