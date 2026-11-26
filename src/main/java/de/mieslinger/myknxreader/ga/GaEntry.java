/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.ga;

import tuwien.auto.calimero.GroupAddress;

/**
 * One group address from the ETS export.
 *
 * @param address the group address, for example 1/0/9
 * @param mainGroup the name of the main group, for example "EG"
 * @param middleGroup the name of the middle group, for example "Licht"
 * @param name the name of the group address, for example "Flur oben -
 * Schalten"
 * @param description the description column of the ETS export, can be empty
 * @param dpst the datapoint type as in the ETS export, for example
 * "DPST-1-1", can be empty
 * @param dptId the datapoint type in KNX notation, for example "1.001", or
 * null if the ETS export has no datapoint type
 * @param subtypeKnown false if the ETS export has only the main number (for
 * example "DPT-9"). Then dptId contains the subtype 001 and the unit of that
 * subtype is possibly incorrect.
 */
public record GaEntry(GroupAddress address, String mainGroup, String middleGroup, String name,
        String description, String dpst, String dptId, boolean subtypeKnown) {

    /**
     * @return true if the ETS export has a datapoint type for this address
     */
    public boolean hasDpt() {
        return dptId != null;
    }

    /**
     * @return the main number of the datapoint type (9 for "9.008"), or -1 if
     * there is no datapoint type
     */
    public int mainNumber() {
        return dptId == null ? -1 : DptIds.mainNumber(dptId);
    }

    /**
     * @return the address as text, for example "1/0/9"
     */
    public String addressText() {
        return address.toString();
    }

    /**
     * Gives the name in the format of version 1.x: main group, middle group,
     * name and description with "-" between them. The column dst_desc of the
     * table knx_log contains this text.
     *
     * @return for example "EG-Licht-Flur oben - Schalten-Flur Licht Treppe"
     */
    public String combinedName() {
        return mainGroup + "-" + middleGroup + "-" + name + "-" + description;
    }
}
