/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.knx;

import de.mieslinger.myknxreader.ga.DptIds;
import de.mieslinger.myknxreader.ga.GaEntry;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Locale;
import java.util.Optional;
import tuwien.auto.calimero.KNXException;
import tuwien.auto.calimero.dptxlator.DPTXlator;
import tuwien.auto.calimero.dptxlator.DPTXlatorBoolean;
import tuwien.auto.calimero.dptxlator.TranslatorTypes;

/**
 * Changes the data of a telegram to a value and a value to the data of a
 * telegram. Calimero does the conversion. This class formats the numbers.
 * <p>
 * Why this class formats the numbers: Calimero uses the locale of the JVM
 * ("23,1 %", "4.000 K") and does not decrease the decimals of a 2-byte float
 * ("249.92000000000002 ppm"). This class always uses a period as decimal
 * separator, no group separator, and the applicable number of decimals.
 * <p>
 * The value types:
 * <ul>
 * <li>DPT 1 and 2: integer (1.x: 0 or 1)</li>
 * <li>DPT 5, 6, 7, 8, 12, 13, 17, 20, 29: integer. 5.001 (percent) and 5.003
 * (angle) have one decimal.</li>
 * <li>DPT 9: a maximum of 2 decimals. DPT 14: the shortest text of the 4-byte
 * float.</li>
 * <li>All other types (3, 10, 11, 16, 18, 19, 232, 249 and more): text, the
 * same as the formatted value.</li>
 * </ul>
 */
public final class DptCodec {

    private DptCodec() {
    }

    /**
     * Changes the data of a telegram with the datapoint type of the entry.
     *
     * @param entry the group address, can be null for an address that is not
     * in the ETS export
     * @param asdu the data of the telegram
     * @return the value. Without a datapoint type, the value contains the
     * data as hexadecimal text.
     */
    public static DecodedValue decode(GaEntry entry, byte[] asdu) {
        if (entry == null || !entry.hasDpt()) {
            return raw(null, asdu);
        }
        return decode(entry.dptId(), entry.subtypeKnown(), asdu);
    }

    /**
     * Changes the data of a telegram.
     *
     * @param dptId the datapoint type, for example "9.008"
     * @param withUnit false if the subtype is not known and the unit is
     * possibly incorrect. Then the formatted value has no unit.
     * @param asdu the data of the telegram
     * @return the value. If the conversion fails, the value contains the data
     * as hexadecimal text.
     */
    public static DecodedValue decode(String dptId, boolean withUnit, byte[] asdu) {
        String hex = hex(asdu);
        DPTXlator t;
        try {
            t = TranslatorTypes.createTranslator(dptId, asdu);
        } catch (KNXException | RuntimeException e) {
            // No translator for this type, or the data has an incorrect length.
            return raw(dptId, asdu);
        }
        int main = DptIds.mainNumber(dptId);
        String unit = withUnit ? t.getType().getUnit() : "";
        try {
            switch (main) {
                case 1, 2 -> {
                    long v = Math.round(t.getNumericValue());
                    return new DecodedValue(dptId, t.getValue(), v, hex);
                }
                case 17, 20 -> {
                    // scene number, enumeration: the text from Calimero ("5",
                    // "comfort") is better than a number with a unit.
                    long v = Math.round(t.getNumericValue());
                    return new DecodedValue(dptId, t.getValue(), v, hex);
                }
                case 5, 6, 7, 8, 12, 13, 29 -> {
                    int decimals = "5.001".equals(dptId) || "5.003".equals(dptId) ? 1 : 0;
                    BigDecimal bd = BigDecimal.valueOf(t.getNumericValue()).setScale(decimals, RoundingMode.HALF_UP);
                    return numeric(dptId, bd, unit, hex);
                }
                case 9 -> {
                    BigDecimal bd = BigDecimal.valueOf(t.getNumericValue()).setScale(2, RoundingMode.HALF_UP);
                    return numeric(dptId, bd, unit, hex);
                }
                case 14 -> {
                    BigDecimal bd = new BigDecimal(Float.toString((float) t.getNumericValue()));
                    return numeric(dptId, bd, unit, hex);
                }
                default -> {
                    String s = t.getValue();
                    return new DecodedValue(dptId, s, s, hex);
                }
            }
        } catch (Exception e) {
            return raw(dptId, asdu);
        }
    }

    /**
     * Makes the value of a telegram without a datapoint type: the data as
     * hexadecimal text ("0x" and the digits) in "formatted" and "value".
     *
     * @param dptId the datapoint type or null
     * @param asdu the data
     * @return the value
     */
    public static DecodedValue raw(String dptId, byte[] asdu) {
        String hex = hex(asdu);
        String text = "0x" + hex;
        return new DecodedValue(dptId, text, text, hex);
    }

    private static DecodedValue numeric(String dptId, BigDecimal bd, String unit, String hex) {
        Number value = toNumber(bd);
        String number = value instanceof BigDecimal b ? b.toPlainString() : value.toString();
        String formatted = unit == null || unit.isEmpty() ? number : number + " " + unit;
        return new DecodedValue(dptId, formatted, value, hex);
    }

    /**
     * Makes a Long for an integer and a BigDecimal without zero digits at the end for
     * all other numbers. Thus the JSON contains 781 and 21.5, not 781.0 and
     * 21.50.
     */
    static Number toNumber(BigDecimal bd) {
        BigDecimal s = bd.stripTrailingZeros();
        if (s.signum() == 0) {
            return 0L;
        }
        if (s.scale() <= 0) {
            try {
                return s.longValueExact();
            } catch (ArithmeticException e) {
                return s.doubleValue();
            }
        }
        if (s.scale() > 12) {
            return s.doubleValue();
        }
        return s;
    }

    /**
     * Changes a value from JSON (PUT /api/ga/...) to the data of a telegram.
     *
     * @param dptId the datapoint type of the group address
     * @param value a Boolean, a Number or a String
     * @return the translator with the data
     * @throws ValueException if the value is not applicable for the type
     */
    public static DPTXlator encode(String dptId, Object value) throws ValueException {
        DPTXlator t = translator(dptId);
        int main = DptIds.mainNumber(dptId);
        if (value == null) {
            throw new ValueException("Der Wert fehlt. Beispiel: {\"value\": 1}");
        }
        try {
            if (main == 1) {
                ((DPTXlatorBoolean) t).setValue(toBoolean(dptId, value));
                return t;
            }
            if (value instanceof Boolean) {
                throw new ValueException("true/false passt nur zu DPT 1.x, nicht zu DPT " + dptId);
            }
            if (value instanceof Number n) {
                t.setValue(n.doubleValue());
            } else {
                String s = value.toString().trim();
                Double d = isNumericType(main) ? parseNumber(s) : null;
                if (d != null) {
                    t.setValue(d);
                } else {
                    t.setValue(s);
                }
            }
            return t;
        } catch (tuwien.auto.calimero.KNXFormatException e) {
            throw new ValueException("Ungültiger Wert für DPT " + dptId + ": " + e.getMessage());
        } catch (RuntimeException e) {
            throw new ValueException("Ungültiger Wert für DPT " + dptId + ": " + e.getMessage());
        }
    }

    /**
     * Changes a value from the command line to the data of a telegram. A
     * number on the command line becomes a number.
     *
     * @param dptId the datapoint type
     * @param text the value, for example "1", "ein", "21,5" or "Hallo"
     * @return the translator with the data
     * @throws ValueException if the value is not applicable for the type
     */
    public static DPTXlator encodeText(String dptId, String text) throws ValueException {
        int main = DptIds.mainNumber(dptId);
        if (main != 1 && isNumericType(main)) {
            Double d = parseNumber(text);
            if (d != null) {
                return encode(dptId, d);
            }
        }
        return encode(dptId, text);
    }

    /**
     * Makes a value from a text in the column "value" of the table knx_log.
     * Version 1.x did not keep the data of the telegram. The cache uses this
     * method for the rows of version 1.x.
     *
     * @param dptId the datapoint type
     * @param withUnit see {@link #decode(String, boolean, byte[])}
     * @param stored the text, for example "21.48 °C" or "on"
     * @return the value, or empty if Calimero cannot read the text
     */
    public static Optional<DecodedValue> fromStoredText(String dptId, boolean withUnit, String stored) {
        if (dptId == null || stored == null || stored.isEmpty()) {
            return Optional.empty();
        }
        try {
            DPTXlator t = translator(dptId);
            t.setValue(stored);
            return Optional.of(decode(dptId, withUnit, t.getData()));
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    /**
     * @param data bytes, can be null
     * @return the bytes as lowercase hexadecimal digits without a prefix
     */
    public static String hex(byte[] data) {
        if (data == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder(data.length * 2);
        for (byte b : data) {
            sb.append(Character.forDigit((b >> 4) & 0xf, 16)).append(Character.forDigit(b & 0xf, 16));
        }
        return sb.toString();
    }

    private static DPTXlator translator(String dptId) throws ValueException {
        try {
            return TranslatorTypes.createTranslator(dptId);
        } catch (KNXException | RuntimeException e) {
            throw new ValueException("Für DPT " + dptId + " gibt es keine Umwandlung in Calimero");
        }
    }

    private static boolean isNumericType(int main) {
        return switch (main) {
            case 5, 6, 7, 8, 9, 12, 13, 14, 17, 20, 29 -> true;
            default -> false;
        };
    }

    private static boolean toBoolean(String dptId, Object value) throws ValueException {
        if (value instanceof Boolean b) {
            return b;
        }
        if (value instanceof Number n) {
            double d = n.doubleValue();
            if (d == 0) {
                return false;
            }
            if (d == 1) {
                return true;
            }
            throw new ValueException("DPT " + dptId + " braucht 0 oder 1, nicht " + n);
        }
        String s = value.toString().trim().toLowerCase(Locale.ROOT);
        switch (s) {
            case "1", "ein", "an", "on", "true" -> {
                return true;
            }
            case "0", "aus", "off", "false" -> {
                return false;
            }
            default -> {
                // DPT-specific texts of Calimero, for example "up", "down",
                // "start", "stop"
                try {
                    DPTXlatorBoolean t = new DPTXlatorBoolean(dptId);
                    t.setValue(s);
                    return t.getValueBoolean();
                } catch (Exception e) {
                    throw new ValueException("DPT " + dptId + " braucht 0, 1, ein, aus, on, off, true oder false, nicht \"" + value + "\"");
                }
            }
        }
    }

    /**
     * Reads a number with a period or a comma as decimal separator.
     *
     * @return the number, or null if the text is not a number
     */
    static Double parseNumber(String s) {
        if (s == null) {
            return null;
        }
        String t = s.trim();
        if (t.isEmpty() || !t.matches("[+-]?\\d+([.,]\\d+)?")) {
            return null;
        }
        return Double.valueOf(t.replace(',', '.'));
    }
}
