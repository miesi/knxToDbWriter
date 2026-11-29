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
 * Finds the pairs of a command address and a status address, and puts the
 * pairs with the same label together as one light.
 * <p>
 * All rules apply in one middle group. The comparison is case-sensitive. The
 * text in front of the suffix (the label) must be the same.
 * <ul>
 * <li>Switch pair: the command name ends with " - Schalten", the status name
 * ends with " - Status". Example: "Flur oben - Schalten" (1/0/9) and "Flur
 * oben - Status" (1/0/10). If no " - Schalten" address is available, a name
 * without a suffix is the command address: "Flur oben" and "Flur oben -
 * Status".</li>
 * <li>Dimmer pair: the command name ends with a suffix from
 * {@link #DIM_SUFFIXES}, the status name ends with a suffix from
 * {@link #DIM_STATUS_SUFFIXES}. The two addresses must have DPT 5.</li>
 * </ul>
 * Each address that is not part of a pair gets one or more causes. The web
 * page "Nicht konform" shows these addresses.
 */
public final class Pairing {

    /** Suffix of a switch address. */
    public static final String SWITCH_SUFFIX = " - Schalten";
    /** Suffix of a switch status address. */
    public static final String STATUS_SUFFIX = " - Status";
    /** Suffixes of a dimmer address (brightness in percent, DPT 5). */
    public static final List<String> DIM_SUFFIXES = List.of(
            " - Dimmen absolut",
            " - Dimmen absolut (Helligkeit)");
    /** Suffixes of a dimmer status address (brightness in percent, DPT 5). */
    public static final List<String> DIM_STATUS_SUFFIXES = List.of(
            " - Status Dimmwert",
            " - Status dimmen",
            " - Dimmer Status (%)");

    /**
     * The type of a pair.
     */
    public enum Kind {
        /** On and off. */
        SWITCH,
        /** Brightness in percent. */
        DIM
    }

    /**
     * The causes why an address is not part of a pair. The texts are German
     * because the web pages show them.
     */
    public enum Reason {
        NO_SUFFIX("Name passt zu keiner Paar-Regel"),
        SWITCH_WITHOUT_STATUS("\"Schalten\" ohne passendes \"Status\" in derselben Mittelgruppe"),
        STATUS_WITHOUT_SWITCH("\"Status\" ohne passendes \"Schalten\" oder gleichen Namen ohne Zusatz in derselben Mittelgruppe"),
        DIM_WITHOUT_STATUS("\"Dimmen absolut\" ohne passenden Dimmwert-Status in derselben Mittelgruppe"),
        DIM_STATUS_WITHOUT_DIM("Dimmwert-Status ohne passendes \"Dimmen absolut\" in derselben Mittelgruppe"),
        DUPLICATE_NAME("Name mehrfach in derselben Mittelgruppe"),
        NO_DPT("Kein Datenpunkttyp (DPT) in der ETS-Datei"),
        PARTNER_WITHOUT_DPT("Die Partner-Adresse hat keinen Datenpunkttyp (DPT)"),
        DIM_NOT_DPT5("Dimmer-Paare brauchen DPT 5 bei beiden Adressen");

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
     * A pair of a command address and a status address.
     *
     * @param label the common text in front of the suffix, for example "Flur
     * oben"
     * @param kind switch or dimmer
     * @param commandGa the address that receives the command
     * @param statusGa the address that shows the state
     */
    public record Pair(String label, Kind kind, GaEntry commandGa, GaEntry statusGa) {

        /**
         * @return the description of the command address, or of the status
         * address if the command address has no description
         */
        public String description() {
            return commandGa.description().isEmpty() ? statusGa.description() : commandGa.description();
        }
    }

    /**
     * One light on the overview page: the pairs with the same label in one
     * middle group. One of the two pairs can be null, not both.
     *
     * @param label the label, for example "Flur oben"
     * @param switchPair the switch pair or null
     * @param dimPair the dimmer pair or null
     */
    public record Light(String label, Pair switchPair, Pair dimPair) {

        /**
         * @return the switch pair, or the dimmer pair if no switch pair is
         * available
         */
        public Pair main() {
            return switchPair != null ? switchPair : dimPair;
        }

        /**
         * @return the description of the switch pair, else of the dimmer pair
         */
        public String description() {
            String d = switchPair == null ? "" : switchPair.description();
            return d.isEmpty() && dimPair != null ? dimPair.description() : d;
        }
    }

    /**
     * An address that is not part of a pair.
     *
     * @param entry the address
     * @param reasons one or more causes
     */
    public record NonConformant(GaEntry entry, Set<Reason> reasons) {

    }

    /**
     * The result of the analysis.
     *
     * @param pairs all pairs (switch and dimmer), in the sequence of the file
     * @param lights the lights, in the sequence of the file
     * @param nonConformant the addresses that are not part of a pair, in the
     * sequence of the file
     * @param pairByAddress the pair for each address of a pair
     */
    public record Result(List<Pair> pairs, List<Light> lights, List<NonConformant> nonConformant,
            Map<GroupAddress, Pair> pairByAddress) {

        /**
         * @param kind switch or dimmer
         * @return the number of pairs of this kind
         */
        public long count(Kind kind) {
            return pairs.stream().filter(p -> p.kind() == kind).count();
        }

        /**
         * @param main the main group number
         * @param middle the middle group number
         * @return the lights of this middle group
         */
        public List<Light> lightsOf(int main, int middle) {
            List<Light> l = new ArrayList<>();
            for (Light light : lights) {
                GroupAddress ga = light.main().commandGa().address();
                if (ga.getMainGroup() == main && ga.getMiddleGroup() == middle) {
                    l.add(light);
                }
            }
            return l;
        }
    }

    /** The role of an address in a pair rule. */
    private enum Role {
        SWITCH, STATUS, DIM, DIM_STATUS, NONE
    }

    private Pairing() {
    }

    /**
     * Finds the pairs in the catalog.
     *
     * @param catalog the group addresses
     * @return the pairs, the lights and the addresses that are not part of a
     * pair
     */
    public static Result analyze(GaCatalog catalog) {
        Map<GroupAddress, Set<Reason>> reasons = new LinkedHashMap<>();
        List<Pair> pairs = new ArrayList<>();
        List<Light> lights = new ArrayList<>();
        for (GaCatalog.MainGroup main : catalog.mainGroups()) {
            for (GaCatalog.MiddleGroup middle : main.middleGroups()) {
                analyzeMiddleGroup(middle, pairs, lights, reasons);
            }
        }
        List<NonConformant> nonConformant = new ArrayList<>();
        for (GaEntry e : catalog.entries()) {
            Set<Reason> r = reasons.get(e.address());
            if (r != null) {
                nonConformant.add(new NonConformant(e, Collections.unmodifiableSet(r)));
            }
        }
        Map<GroupAddress, Pair> byAddress = new LinkedHashMap<>();
        for (Pair p : pairs) {
            byAddress.put(p.commandGa().address(), p);
            byAddress.put(p.statusGa().address(), p);
        }
        return new Result(List.copyOf(pairs), List.copyOf(lights), List.copyOf(nonConformant),
                Collections.unmodifiableMap(byAddress));
    }

    private static void analyzeMiddleGroup(GaCatalog.MiddleGroup middle, List<Pair> pairs, List<Light> lights,
            Map<GroupAddress, Set<Reason>> reasons) {
        Map<Role, Map<String, List<GaEntry>>> byRole = new LinkedHashMap<>();
        for (Role r : Role.values()) {
            byRole.put(r, new LinkedHashMap<>());
        }
        // The labels in the sequence of the file. The lights use this
        // sequence.
        Set<String> labels = new LinkedHashSet<>();
        for (GaEntry e : middle.entries()) {
            String name = e.name();
            Role role = Role.NONE;
            String label = name;
            String suffix = match(name, DIM_SUFFIXES);
            if (suffix != null) {
                role = Role.DIM;
            } else if ((suffix = match(name, DIM_STATUS_SUFFIXES)) != null) {
                role = Role.DIM_STATUS;
            } else if (name.endsWith(SWITCH_SUFFIX)) {
                role = Role.SWITCH;
                suffix = SWITCH_SUFFIX;
            } else if (name.endsWith(STATUS_SUFFIX)) {
                role = Role.STATUS;
                suffix = STATUS_SUFFIX;
            }
            if (suffix != null) {
                label = name.substring(0, name.length() - suffix.length()).trim();
            }
            byRole.get(role).computeIfAbsent(label, k -> new ArrayList<>()).add(e);
            labels.add(label);
        }

        Map<String, List<GaEntry>> bare = byRole.get(Role.NONE);
        Map<String, List<GaEntry>> switches = byRole.get(Role.SWITCH);
        Map<String, List<GaEntry>> statuses = byRole.get(Role.STATUS);
        // A name without a suffix is the switch address if no " - Schalten"
        // address with this label is available, but a " - Status" address is.
        Set<String> bareUsed = new LinkedHashSet<>();
        Map<String, List<GaEntry>> switchCommands = new LinkedHashMap<>(switches);
        for (String label : statuses.keySet()) {
            if (!switches.containsKey(label) && bare.containsKey(label)) {
                switchCommands.put(label, bare.get(label));
                bareUsed.add(label);
            }
        }

        Map<String, Pair> switchPairs = match(Kind.SWITCH, switchCommands, statuses,
                Reason.SWITCH_WITHOUT_STATUS, Reason.STATUS_WITHOUT_SWITCH, reasons);
        Map<String, Pair> dimPairs = match(Kind.DIM, byRole.get(Role.DIM), byRole.get(Role.DIM_STATUS),
                Reason.DIM_WITHOUT_STATUS, Reason.DIM_STATUS_WITHOUT_DIM, reasons);

        for (Map.Entry<String, List<GaEntry>> b : bare.entrySet()) {
            if (bareUsed.contains(b.getKey())) {
                continue;
            }
            for (GaEntry e : b.getValue()) {
                add(reasons, e, Reason.NO_SUFFIX);
                if (!e.hasDpt()) {
                    add(reasons, e, Reason.NO_DPT);
                }
            }
        }

        for (String label : labels) {
            Pair sw = switchPairs.get(label);
            Pair dim = dimPairs.get(label);
            if (sw != null) {
                pairs.add(sw);
            }
            if (dim != null) {
                pairs.add(dim);
            }
            if (sw != null || dim != null) {
                lights.add(new Light(label, sw, dim));
            }
        }
    }

    /**
     * Applies one pair rule to the addresses of one middle group.
     *
     * @return the pairs by label
     */
    private static Map<String, Pair> match(Kind kind, Map<String, List<GaEntry>> commands,
            Map<String, List<GaEntry>> statuses, Reason commandAlone, Reason statusAlone,
            Map<GroupAddress, Set<Reason>> reasons) {
        Set<String> labels = new LinkedHashSet<>(commands.keySet());
        labels.addAll(statuses.keySet());
        Map<String, Pair> result = new LinkedHashMap<>();
        for (String label : labels) {
            List<GaEntry> cmd = commands.getOrDefault(label, List.of());
            List<GaEntry> st = statuses.getOrDefault(label, List.of());
            if (cmd.isEmpty()) {
                st.forEach(e -> add(reasons, e, statusAlone));
            } else if (st.isEmpty()) {
                cmd.forEach(e -> add(reasons, e, commandAlone));
            } else if (cmd.size() > 1 || st.size() > 1) {
                cmd.forEach(e -> add(reasons, e, Reason.DUPLICATE_NAME));
                st.forEach(e -> add(reasons, e, Reason.DUPLICATE_NAME));
            } else {
                GaEntry c = cmd.get(0);
                GaEntry s = st.get(0);
                if (c.hasDpt() && s.hasDpt()) {
                    if (kind == Kind.DIM && (c.mainNumber() != 5 || s.mainNumber() != 5)) {
                        add(reasons, c, Reason.DIM_NOT_DPT5);
                        add(reasons, s, Reason.DIM_NOT_DPT5);
                        continue;
                    }
                    result.put(label, new Pair(label, kind, c, s));
                    continue;
                }
                add(reasons, c, c.hasDpt() ? Reason.PARTNER_WITHOUT_DPT : Reason.NO_DPT);
                add(reasons, s, s.hasDpt() ? Reason.PARTNER_WITHOUT_DPT : Reason.NO_DPT);
            }
            // Addresses without a datapoint type get this cause in addition
            // to the cause above.
            for (GaEntry e : cmd) {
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
        return result;
    }

    /**
     * @return the longest suffix of the list that the name ends with, or null
     */
    private static String match(String name, List<String> suffixes) {
        String best = null;
        for (String s : suffixes) {
            if (name.endsWith(s) && (best == null || s.length() > best.length())) {
                best = s;
            }
        }
        return best;
    }

    private static void add(Map<GroupAddress, Set<Reason>> reasons, GaEntry e, Reason r) {
        reasons.computeIfAbsent(e.address(), k -> EnumSet.noneOf(Reason.class)).add(r);
    }
}
