/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.ga;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import de.mieslinger.myknxreader.TestData;
import java.io.StringReader;
import org.junit.jupiter.api.Test;
import tuwien.auto.calimero.GroupAddress;

class GroupAddressFileTest {

    private final GaCatalog catalog = TestData.catalog();

    @Test
    void readsAllGroupAddresses() {
        assertEquals(32, catalog.size());
        assertEquals(30, catalog.countWithDpt());
    }

    @Test
    void keepsTheStructureOfMainAndMiddleGroups() {
        assertEquals(4, catalog.mainGroups().size());
        GaCatalog.MainGroup eg = catalog.mainGroups().get(0);
        assertEquals(1, eg.number());
        assertEquals("EG", eg.name());
        assertEquals(2, eg.middleGroups().size());
        assertEquals("Licht", eg.middleGroups().get(0).name());
        assertEquals(11, eg.middleGroups().get(0).entries().size());
        assertEquals("Dimmer", eg.middleGroups().get(1).name());
    }

    @Test
    void readsNameDescriptionAndDptWithUmlauts() {
        GaEntry e = catalog.get(new GroupAddress(1, 0, 3)).orElseThrow();
        assertEquals("Küche - Schalten", e.name());
        assertEquals("Küche Arbeitslicht", e.description());
        assertEquals("EG", e.mainGroup());
        assertEquals("Licht", e.middleGroup());
        assertEquals("DPST-1-1", e.dpst());
        assertEquals("1.001", e.dptId());
        assertTrue(e.subtypeKnown());
        assertEquals(1, e.mainNumber());
        assertEquals("EG-Licht-Küche - Schalten-Küche Arbeitslicht", e.combinedName());
    }

    @Test
    void usesSubtype001IfEtsHasOnlyTheMainNumber() {
        GaEntry e = catalog.get(new GroupAddress(5, 0, 1)).orElseThrow();
        assertEquals("Außen", e.name());
        assertEquals("9.001", e.dptId());
        assertFalse(e.subtypeKnown());
    }

    @Test
    void keepsAddressesWithoutDpt() {
        GaEntry e = catalog.get(new GroupAddress(1, 0, 9)).orElseThrow();
        assertFalse(e.hasDpt());
        assertNull(e.dptId());
        assertEquals(-1, e.mainNumber());
    }

    @Test
    void usesTheFirstLineOfADuplicateAddress() {
        GaEntry e = catalog.get(new GroupAddress(5, 6, 0)).orElseThrow();
        assertEquals("Uhrzeit", e.name());
    }

    @Test
    void readsThreeDigitSubtypes() {
        assertEquals("249.600", catalog.get(new GroupAddress(5, 6, 2)).orElseThrow().dptId());
        assertEquals("13.010", catalog.get(new GroupAddress(5, 3, 1)).orElseThrow().dptId());
    }

    @Test
    void acceptsAddressesWithoutMainGroupLine() throws Exception {
        GaCatalog c = GroupAddressFile.parse(new StringReader(" ; ;\"Test\";\"3/2/1\";\"\";\"\";\"\";\"DPST-1-1\";\"Auto\"\n"));
        assertEquals(1, c.size());
        assertEquals("", c.entries().get(0).mainGroup());
        assertEquals(1, c.mainGroups().size());
    }

    @Test
    void convertsDptNotations() {
        assertEquals("9.008", DptIds.normalize("9.8"));
        assertEquals("9.008", DptIds.normalize("9.008"));
        assertEquals("9.008", DptIds.normalize("DPST-9-8"));
        assertEquals("1.001", DptIds.normalize("DPT-1"));
        assertNull(DptIds.normalize("abc"));
        assertEquals("1.001", DptIds.fromEts("DPST-1-1, DPST-1-2").id());
        assertNull(DptIds.fromEts(""));
    }
}
