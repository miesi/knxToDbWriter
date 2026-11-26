/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.ga;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import tuwien.auto.calimero.GroupAddress;

/**
 * All group addresses from the ETS export, in the sequence of the file and
 * in the structure main group, middle group, group address.
 * <p>
 * An object of this class does not change after it is made. Many threads can
 * use it at the same time.
 */
public final class GaCatalog {

    /**
     * A main group, for example 1 "EG".
     *
     * @param number the number of the main group
     * @param name the name
     * @param middleGroups the middle groups in the sequence of the file
     */
    public record MainGroup(int number, String name, List<MiddleGroup> middleGroups) {

    }

    /**
     * A middle group, for example 1/0 "Licht".
     *
     * @param main the number of the main group
     * @param number the number of the middle group
     * @param name the name
     * @param entries the group addresses in the sequence of the file
     */
    public record MiddleGroup(int main, int number, String name, List<GaEntry> entries) {

    }

    private final List<GaEntry> entries;
    private final Map<GroupAddress, GaEntry> byAddress;
    private final List<MainGroup> mainGroups;

    GaCatalog(List<GaEntry> entries, List<MainGroup> mainGroups) {
        this.entries = List.copyOf(entries);
        Map<GroupAddress, GaEntry> m = new LinkedHashMap<>();
        for (GaEntry e : entries) {
            m.putIfAbsent(e.address(), e);
        }
        this.byAddress = Collections.unmodifiableMap(m);
        this.mainGroups = List.copyOf(mainGroups);
    }

    /**
     * @return a catalog without group addresses
     */
    public static GaCatalog empty() {
        return new GaCatalog(List.of(), List.of());
    }

    /**
     * @return all group addresses in the sequence of the file
     */
    public List<GaEntry> entries() {
        return entries;
    }

    /**
     * @param ga the group address
     * @return the entry, or empty if the file does not contain the address
     */
    public Optional<GaEntry> get(GroupAddress ga) {
        return Optional.ofNullable(byAddress.get(ga));
    }

    /**
     * @return the main groups in the sequence of the file
     */
    public List<MainGroup> mainGroups() {
        return mainGroups;
    }

    /**
     * @return the number of group addresses
     */
    public int size() {
        return entries.size();
    }

    /**
     * @return the number of group addresses with a datapoint type
     */
    public long countWithDpt() {
        return entries.stream().filter(GaEntry::hasDpt).count();
    }
}
