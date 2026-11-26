/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.knx;

/**
 * A value is not applicable for a datapoint type. The message is German,
 * because the web pages and the command line tool show it to the user.
 */
public final class ValueException extends Exception {

    private static final long serialVersionUID = 1L;

    /**
     * @param message the German message for the user
     */
    public ValueException(String message) {
        super(message);
    }
}
