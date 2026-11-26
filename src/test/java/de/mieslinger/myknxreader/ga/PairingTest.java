/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.ga;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import de.mieslinger.myknxreader.TestData;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tuwien.auto.calimero.GroupAddress;

class PairingTest {

    private final Pairing.Result result = Pairing.analyze(TestData.catalog());

    private Set<Pairing.Reason> reasons(int main, int middle, int sub) {
        GroupAddress ga = new GroupAddress(main, middle, sub);
        return result.nonConformant().stream()
                .filter(n -> n.entry().address().equals(ga))
                .findFirst()
                .map(Pairing.NonConformant::reasons)
                .orElse(null);
    }

    @Test
    void findsThePairs() {
        List<String> labels = result.pairs().stream()
                .map(p -> p.switchGa().addressText() + " " + p.label() + " " + p.statusGa().addressText())
                .toList();
        assertEquals(List.of("1/0/1 Diele 1/0/2", "1/0/3 Küche 1/0/4", "1/1/0 Wohnen 1/1/1", "2/0/1 Diele 2/0/2"), labels);
    }

    @Test
    void everyAddressIsInAPairOrNonConformant() {
        assertEquals(32, result.pairs().size() * 2 + result.nonConformant().size());
        assertEquals(24, result.nonConformant().size());
    }

    @Test
    void sameLabelInDifferentMainGroupsMakesTwoPairs() {
        assertEquals(2, result.pairs().stream().filter(p -> p.label().equals("Diele")).count());
    }

    @Test
    void pairsOfAMiddleGroup() {
        assertEquals(2, result.pairsOf(1, 0).size());
        assertEquals(1, result.pairsOf(1, 1).size());
        assertEquals(0, result.pairsOf(5, 0).size());
    }

    @Test
    void pairByAddressContainsSwitchAndStatus() {
        assertNotNull(result.pairByAddress().get(new GroupAddress(1, 0, 1)));
        assertNotNull(result.pairByAddress().get(new GroupAddress(1, 0, 2)));
        assertNull(result.pairByAddress().get(new GroupAddress(1, 0, 5)));
    }

    @Test
    void descriptionComesFromTheSwitchAddress() {
        assertEquals("Diele Deckenlicht", result.pairs().get(0).description());
    }

    @Test
    void nameWithoutSuffix() {
        assertEquals(Set.of(Pairing.Reason.NO_SUFFIX), reasons(1, 0, 5));
        assertEquals(Set.of(Pairing.Reason.NO_SUFFIX), reasons(5, 0, 0));
    }

    @Test
    void statusWithoutSwitch() {
        // "Bad" has no suffix. Thus "Bad - Status" has no partner.
        assertEquals(Set.of(Pairing.Reason.STATUS_WITHOUT_SWITCH), reasons(1, 0, 6));
    }

    @Test
    void switchWithoutStatus() {
        assertEquals(Set.of(Pairing.Reason.SWITCH_WITHOUT_STATUS), reasons(1, 0, 7));
    }

    @Test
    void theComparisonIsCaseSensitive() {
        assertEquals(Set.of(Pairing.Reason.NO_SUFFIX), reasons(1, 0, 8));
    }

    @Test
    void noSuffixAndNoDpt() {
        assertEquals(Set.of(Pairing.Reason.NO_SUFFIX, Pairing.Reason.NO_DPT), reasons(1, 0, 9));
    }

    @Test
    void partnerWithoutDpt() {
        assertEquals(Set.of(Pairing.Reason.PARTNER_WITHOUT_DPT), reasons(1, 0, 10));
        assertEquals(Set.of(Pairing.Reason.NO_DPT), reasons(1, 0, 11));
    }

    @Test
    void duplicateName() {
        assertEquals(Set.of(Pairing.Reason.DUPLICATE_NAME), reasons(2, 0, 3));
        assertEquals(Set.of(Pairing.Reason.DUPLICATE_NAME), reasons(2, 0, 4));
        assertEquals(Set.of(Pairing.Reason.DUPLICATE_NAME), reasons(2, 0, 5));
    }
}
