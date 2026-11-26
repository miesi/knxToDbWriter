/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.knx;

/**
 * The type of a group telegram.
 */
public enum TelegramType {
    /** GroupValueWrite: a device writes a value. */
    WRITE("write", "Schreiben"),
    /** GroupValueRead: a device asks for the value. The telegram has no value. */
    READ("read", "Lesen"),
    /** GroupValueResponse: a device sends the value after a read request. */
    RESPONSE("response", "Antwort");

    private final String dbName;
    private final String label;

    TelegramType(String dbName, String label) {
        this.dbName = dbName;
        this.label = label;
    }

    /**
     * @return the text in the column ev_type of the table knx_log and in the
     * JSON
     */
    public String dbName() {
        return dbName;
    }

    /**
     * @return the German text for the web pages
     */
    public String label() {
        return label;
    }

    /**
     * @param dbName the text from the column ev_type. Version 1.x did not
     * write this column (NULL).
     * @return the type. NULL and unknown texts give WRITE.
     */
    public static TelegramType fromDb(String dbName) {
        for (TelegramType t : values()) {
            if (t.dbName.equals(dbName)) {
                return t;
            }
        }
        return WRITE;
    }
}
