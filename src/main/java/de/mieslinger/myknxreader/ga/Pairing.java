/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.ga;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tuwien.auto.calimero.GroupAddress;

/**
 * Finds the pairs of a switch address and a status address.
 * <p>
 * Rule: in the same middle group, the name of the switch address ends with
 * " - Schalten" and the name of the status address ends with " - Status". The
 * text in front of the suffix (the label) is the same. Example: "Flur oben -
 * Schalten" (1/0/9) and "Flur oben - Status" (1/0/10) make the pair "Flur
 * oben".
 * <p>
 * The comparison is case-sensitive. Each address that is not part of a pair
 * gets one or more reasons. The web page "Nicht konform" shows these
 * addresses.
 */
public final class Pairing {

    /** Suffix of a switch address. */
    public static final String SWITCH_SUFFIX = " - Schalten";
    /** Suffix of a status address. */
    public static final String STATUS_SUFFIX = " - Status";

    /**
     * The reasons why an address is not part of a pair. The texts are German
     * because the web pages show them.
     */
    public enum Reason {
        NO_SUFFIX("Name endet nicht auf \"" + SWITCH_SUFFIX.trim() + "\" oder \"" + STATUS_SUFFIX.trim() + "\""),
        SWITCH_WITHOUT_STATUS("\"Schalten\" ohne passendes \"Status\" in derselben Mittelgruppe"),
        STATUS_WITHOUT_SWITCH("\"Status\" ohne passendes \"Schalten\" in derselben Mittelgruppe"),
        DUPLICATE_NAME("Name mehrfach in derselben Mittelgruppe"),
        NO_DPT("Kein Datenpunkttyp (DPT) in der ETS-Datei"),
        PARTNER_WITHOUT_DPT("Die Partner-Adresse hat keinen Datenpunkttyp (DPT)");

        private final String text;

        Reason(String text) {
            this.text = text;
        }

        /**
         * @return the German text for the web page
         */
        public String text() {
            return text;
        }
    }

    /**
     * A pair of a switch address and a status address.
     *
     * @param label the common text in front of the suffix, for example "Flur
     * oben"
     * @param switchGa the address that switches ("... - Schalten")
     * @param statusGa the address that shows the state ("... - Status")
     */
    public record SwitchPair(String label, GaEntry switchGa, GaEntry statusGa) {

        /**
         * @return the description of the switch address, or of the status
         * address if the switch address has no description
         */
        public String description() {
            return switchGa.description().isEmpty() ? statusGa.description() : switchGa.description();
        }
    }

    /**
     * An address that is not part of a pair.
     *
     * @param entry the address
     * @param reasons one or more reasons
     */
    public record NonConformant(GaEntry entry, Set<Reason> reasons) {

    }

    /**
     * The result of the analysis.
     *
     * @param pairs the pairs in the sequence of the file
     * @param nonConformant the addresses that are not part of a pair, in the
     * sequence of the file
     * @param pairByAddress the pair for each address of a pair (switch and
     * status)
     */
    public record Result(List<SwitchPair> pairs, List<NonConformant> nonConformant,
            Map<GroupAddress, SwitchPair> pairByAddress) {

        /**
         * @param main the main group number
         * @param middle the middle group number
         * @return the pairs of this middle group
         */
        public List<SwitchPair> pairsOf(int main, int middle) {
            List<SwitchPair> l = new ArrayList<>();
            for (SwitchPair p : pairs) {
                GroupAddress ga = p.switchGa().address();
                if (ga.getMainGroup() == main && ga.getMiddleGroup() == middle) {
                    l.add(p);
                }
            }
            return l;
        }
    }

    private Pairing() {
    }

    /**
     * Finds the pairs in the catalog.
     *
     * @param catalog the group addresses
     * @return the pairs and the addresses that are not part of a pair
     */
    public static Result analyze(GaCatalog catalog) {
        Map<GroupAddress, Set<Reason>> reasons = new LinkedHashMap<>();
        List<SwitchPair> pairs = new ArrayList<>();
        for (GaCatalog.MainGroup main : catalog.mainGroups()) {
            for (GaCatalog.MiddleGroup middle : main.middleGroups()) {
                analyzeMiddleGroup(middle, pairs, reasons);
            }
        }
        List<NonConformant> nonConformant = new ArrayList<>();
        for (GaEntry e : catalog.entries()) {
            Set<Reason> r = reasons.get(e.address());
            if (r != null) {
                nonConformant.add(new NonConformant(e, Collections.unmodifiableSet(r)));
            }
        }
        Map<GroupAddress, SwitchPair> byAddress = new LinkedHashMap<>();
        for (SwitchPair p : pairs) {
            byAddress.put(p.switchGa().address(), p);
            byAddress.put(p.statusGa().address(), p);
        }
        return new Result(List.copyOf(pairs), List.copyOf(nonConformant), Collections.unmodifiableMap(byAddress));
    }

    private static void analyzeMiddleGroup(GaCatalog.MiddleGroup middle, List<SwitchPair> pairs,
            Map<GroupAddress, Set<Reason>> reasons) {
        Map<String, List<GaEntry>> switches = new LinkedHashMap<>();
        Map<String, List<GaEntry>> statuses = new LinkedHashMap<>();
        Set<String> labels = new LinkedHashSet<>();
        for (GaEntry e : middle.entries()) {
            String name = e.name();
            if (name.endsWith(SWITCH_SUFFIX)) {
                String label = label(name, SWITCH_SUFFIX);
                switches.computeIfAbsent(label, k -> new ArrayList<>()).add(e);
                labels.add(label);
            } else if (name.endsWith(STATUS_SUFFIX)) {
                String label = label(name, STATUS_SUFFIX);
                statuses.computeIfAbsent(label, k -> new ArrayList<>()).add(e);
                labels.add(label);
            } else {
                add(reasons, e, Reason.NO_SUFFIX);
                if (!e.hasDpt()) {
                    add(reasons, e, Reason.NO_DPT);
                }
            }
        }
        for (String label : labels) {
            List<GaEntry> sw = switches.getOrDefault(label, List.of());
            List<GaEntry> st = statuses.getOrDefault(label, List.of());
            if (sw.isEmpty()) {
                st.forEach(e -> add(reasons, e, Reason.STATUS_WITHOUT_SWITCH));
            } else if (st.isEmpty()) {
                sw.forEach(e -> add(reasons, e, Reason.SWITCH_WITHOUT_STATUS));
            } else if (sw.size() > 1 || st.size() > 1) {
                sw.forEach(e -> add(reasons, e, Reason.DUPLICATE_NAME));
                st.forEach(e -> add(reasons, e, Reason.DUPLICATE_NAME));
            } else {
                GaEntry s = sw.get(0);
                GaEntry t = st.get(0);
                if (s.hasDpt() && t.hasDpt()) {
                    pairs.add(new SwitchPair(label, s, t));
                    continue;
                }
                add(reasons, s, s.hasDpt() ? Reason.PARTNER_WITHOUT_DPT : Reason.NO_DPT);
                add(reasons, t, t.hasDpt() ? Reason.PARTNER_WITHOUT_DPT : Reason.NO_DPT);
            }
            // Addresses with a suffix but without a datapoint type get this
            // reason in addition to the reason above.
            for (GaEntry e : sw) {
                if (!e.hasDpt()) {
                    add(reasons, e, Reason.NO_DPT);
                }
            }
            for (GaEntry e : st) {
                if (!e.hasDpt()) {
                    add(reasons, e, Reason.NO_DPT);
                }
            }
        }
    }

    private static String label(String name, String suffix) {
        return name.substring(0, name.length() - suffix.length()).trim();
    }

    private static void add(Map<GroupAddress, Set<Reason>> reasons, GaEntry e, Reason r) {
        reasons.computeIfAbsent(e.address(), k -> EnumSet.noneOf(Reason.class)).add(r);
    }
}
