/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.ga;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import de.mieslinger.myknxreader.TestData;
import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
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

    private static Pairing.Result analyze(String... names) {
        // One middle group 1/0 with DPT 1.001, except for names that end with
        // "|5" (DPT 5.001) or "|" (no DPT).
        StringBuilder csv = new StringBuilder("\"EG\"; ; ;\"1/-/-\";\"\";\"\";\"\";\"\";\"Auto\"\r\n"
                + " ;\"Licht\"; ;\"1/0/-\";\"\";\"\";\"\";\"\";\"Auto\"\r\n");
        for (int i = 0; i < names.length; i++) {
            String n = names[i];
            String dpt = "DPST-1-1";
            if (n.endsWith("|5")) {
                dpt = "DPST-5-1";
                n = n.substring(0, n.length() - 2);
            } else if (n.endsWith("|")) {
                dpt = "";
                n = n.substring(0, n.length() - 1);
            }
            csv.append(" ; ;\"").append(n).append("\";\"1/0/").append(i).append("\";\"\";\"\";\"\";\"")
                    .append(dpt).append("\";\"Auto\"\r\n");
        }
        try {
            return Pairing.analyze(GroupAddressFile.parse(new StringReader(csv.toString())));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static List<String> describe(Pairing.Result r) {
        return r.pairs().stream()
                .map(p -> p.kind() + " " + p.commandGa().addressText() + " " + p.label() + " " + p.statusGa().addressText())
                .toList();
    }

    @Test
    void findsThePairs() {
        assertEquals(List.of(
                "SWITCH 1/0/1 Diele 1/0/2",
                "SWITCH 1/0/3 Küche 1/0/4",
                "SWITCH 1/0/5 Bad 1/0/6",
                "SWITCH 1/1/0 Wohnen 1/1/1",
                "DIM 1/1/3 Wohnen 1/1/4",
                "DIM 1/1/5 Esstisch 1/1/6",
                "SWITCH 2/0/1 Diele 2/0/2"), describe(result));
        assertEquals(5, result.count(Pairing.Kind.SWITCH));
        assertEquals(2, result.count(Pairing.Kind.DIM));
    }

    @Test
    void everyAddressIsInAPairOrNonConformant() {
        assertEquals(40, result.pairs().size() * 2 + result.nonConformant().size());
        assertEquals(26, result.nonConformant().size());
    }

    @Test
    void sameLabelInDifferentMainGroupsMakesTwoPairs() {
        assertEquals(2, result.pairs().stream().filter(p -> p.label().equals("Diele")).count());
    }

    @Test
    void lightsPutSwitchAndDimmerTogether() {
        List<Pairing.Light> l = result.lightsOf(1, 1);
        assertEquals(2, l.size());
        assertEquals("Wohnen", l.get(0).label());
        assertEquals("1/1/0", l.get(0).switchPair().commandGa().addressText());
        assertEquals("1/1/3", l.get(0).dimPair().commandGa().addressText());
        assertEquals("Wohnen Decke", l.get(0).description());
        assertEquals("Esstisch", l.get(1).label());
        assertNull(l.get(1).switchPair());
        assertEquals("1/1/6", l.get(1).main().statusGa().addressText());
        assertEquals(3, result.lightsOf(1, 0).size());
        assertEquals(0, result.lightsOf(5, 0).size());
        assertEquals(6, result.lights().size());
    }

    @Test
    void pairByAddressContainsCommandAndStatus() {
        assertNotNull(result.pairByAddress().get(new GroupAddress(1, 0, 1)));
        assertNotNull(result.pairByAddress().get(new GroupAddress(1, 0, 2)));
        assertEquals(Pairing.Kind.DIM, result.pairByAddress().get(new GroupAddress(1, 1, 4)).kind());
        assertNull(result.pairByAddress().get(new GroupAddress(1, 0, 7)));
    }

    @Test
    void descriptionComesFromTheCommandAddress() {
        assertEquals("Diele Deckenlicht", result.pairs().get(0).description());
    }

    @Test
    void nameWithoutSuffix() {
        assertEquals(Set.of(Pairing.Reason.NO_SUFFIX), reasons(5, 0, 0));
    }

    @Test
    void nameWithoutSuffixIsTheSwitchOfAStatus() {
        assertNull(reasons(1, 0, 5));
        assertNull(reasons(1, 0, 6));
    }

    @Test
    void schaltenHasPriorityOverANameWithoutSuffix() {
        Pairing.Result r = analyze("Flur", "Flur - Schalten", "Flur - Status");
        assertEquals(List.of("SWITCH 1/0/1 Flur 1/0/2"), describe(r));
        assertEquals(Set.of(Pairing.Reason.NO_SUFFIX), r.nonConformant().get(0).reasons());
    }

    @Test
    void twoNamesWithoutSuffixAreDuplicates() {
        Pairing.Result r = analyze("Flur", "Flur", "Flur - Status");
        assertEquals(List.of(), r.pairs());
        assertEquals(3, r.nonConformant().size());
        r.nonConformant().forEach(n -> assertEquals(Set.of(Pairing.Reason.DUPLICATE_NAME), n.reasons()));
    }

    @Test
    void longerNamesWithAHyphenPairToo() {
        Pairing.Result r = analyze("Flur - Nacht", "Flur - Nacht - Status");
        assertEquals(List.of("SWITCH 1/0/0 Flur - Nacht 1/0/1"), describe(r));
    }

    @Test
    void statusWithoutSwitch() {
        assertEquals(Set.of(Pairing.Reason.STATUS_WITHOUT_SWITCH), reasons(1, 0, 12));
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

    @Test
    void dimmerWithoutStatus() {
        assertEquals(Set.of(Pairing.Reason.DIM_WITHOUT_STATUS), reasons(1, 1, 7));
    }

    @Test
    void dimmerStatusWithoutDimmer() {
        Pairing.Result r = analyze("Flur - Status Dimmwert|5");
        assertEquals(Set.of(Pairing.Reason.DIM_STATUS_WITHOUT_DIM), r.nonConformant().get(0).reasons());
    }

    @Test
    void dimmerNeedsDpt5() {
        assertEquals(Set.of(Pairing.Reason.DIM_NOT_DPT5), reasons(1, 1, 8));
        assertEquals(Set.of(Pairing.Reason.DIM_NOT_DPT5), reasons(1, 1, 9));
    }

    @Test
    void allDimmerSuffixesPair() {
        Pairing.Result r = analyze(
                "A - Dimmen absolut|5", "A - Status Dimmwert|5",
                "B - Dimmen absolut (Helligkeit)|5", "B - Status dimmen|5",
                "C - Dimmen absolut|5", "C - Dimmer Status (%)|5");
        assertEquals(List.of("DIM 1/0/0 A 1/0/1", "DIM 1/0/2 B 1/0/3", "DIM 1/0/4 C 1/0/5"), describe(r));
        assertEquals(List.of(), r.nonConformant());
    }

    @Test
    void colorTemperatureIsNotADimmer() {
        Pairing.Result r = analyze("A - Dimmen absolut (% KW)|5", "A - Status Dimmwert|5");
        assertEquals(List.of(), r.pairs());
        assertEquals(Set.of(Pairing.Reason.NO_SUFFIX), r.nonConformant().get(0).reasons());
        assertEquals(Set.of(Pairing.Reason.DIM_STATUS_WITHOUT_DIM), r.nonConformant().get(1).reasons());
    }

    @Test
    void dimmerWithoutDpt() {
        Pairing.Result r = analyze("A - Dimmen absolut|", "A - Status Dimmwert|5");
        assertEquals(Set.of(Pairing.Reason.NO_DPT), r.nonConformant().get(0).reasons());
        assertEquals(Set.of(Pairing.Reason.PARTNER_WITHOUT_DPT), r.nonConformant().get(1).reasons());
    }
}
