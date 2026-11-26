/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.knx;

/**
 * The value of a telegram after the conversion with the datapoint type.
 *
 * @param dpt the datapoint type, for example "9.008", or null if the type is
 * unknown
 * @param formatted the value with the unit, for example "781 ppm"
 * @param value the value as a number (Long or BigDecimal) for numeric types,
 * and the same text as "formatted" for all other types
 * @param asdu the data of the telegram (application service data unit) as
 * hexadecimal digits, for example "34c4"
 */
public record DecodedValue(String dpt, String formatted, Object value, String asdu) {

    /**
     * @return true if the value is a number
     */
    public boolean isNumeric() {
        return value instanceof Number;
    }
}
