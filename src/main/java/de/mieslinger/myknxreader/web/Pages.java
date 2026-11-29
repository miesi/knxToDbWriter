/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.web;

import static de.mieslinger.myknxreader.web.Html.esc;

import de.mieslinger.myknxreader.ga.GaCatalog;
import de.mieslinger.myknxreader.ga.GaEntry;
import de.mieslinger.myknxreader.ga.Pairing;
import de.mieslinger.myknxreader.knx.Telegram;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import tuwien.auto.calimero.GroupAddress;

/**
 * The pages "Übersicht", "Gruppenadressen", "Nicht konform" and "Status".
 */
final class Pages {

    private Pages() {
    }

    /**
     * The overview: all lights (switch pairs and dimmer pairs), sorted by main
     * group and middle group. The status updates live. The buttons send a PUT
     * to the REST API.
     */
    static String overview(WebContext ctx) {
        StringBuilder sb = new StringBuilder(16384);
        sb.append("<p class=\"hint\">Paare aus \"... - Schalten\" (oder gleichem Namen ohne Zusatz) und \"... - Status\", ")
                .append("dazu Dimmer aus \"... - Dimmen absolut\" und Dimmwert-Status, jeweils in derselben Mittelgruppe. ")
                .append("Alle anderen Adressen stehen unter <a href=\"/nicht-konform\">Nicht konform</a>.</p>\n");
        int count = 0;
        for (GaCatalog.MainGroup main : ctx.catalog().mainGroups()) {
            StringBuilder section = new StringBuilder();
            for (GaCatalog.MiddleGroup middle : main.middleGroups()) {
                List<Pairing.Light> lights = ctx.pairing().lightsOf(main.number(), middle.number());
                if (lights.isEmpty()) {
                    continue;
                }
                boolean dim = lights.stream().anyMatch(l -> l.dimPair() != null);
                section.append("<h3>").append(esc(middle.name())).append("</h3>\n")
                        .append("<table class=\"pairs\"><thead><tr><th>Name</th><th>Status</th><th>Schalten</th>");
                if (dim) {
                    section.append("<th>Helligkeit</th><th>Dimmen</th>");
                }
                section.append("<th>Zuletzt</th></tr></thead><tbody>\n");
                for (Pairing.Light l : lights) {
                    section.append(lightRow(ctx, l, dim));
                    count++;
                }
                section.append("</tbody></table>\n");
            }
            if (!section.isEmpty()) {
                sb.append("<section>\n<h2>").append(esc(main.name())).append("</h2>\n").append(section).append("</section>\n");
            }
        }
        if (count == 0) {
            sb.append("<p>Die ETS-Datei enthält keine Paare.</p>\n");
        }
        return Html.page("Übersicht", "/", sb.toString(), true, ctx);
    }

    private static String lightRow(WebContext ctx, Pairing.Light l, boolean dimColumns) {
        Pairing.Pair sw = l.switchPair();
        Pairing.Pair dim = l.dimPair();
        GaEntry st = l.main().statusGa();
        Telegram last = ctx.cache().get(st.address()).orElse(null);
        StringBuilder sb = new StringBuilder(1024);
        sb.append("<tr><td><a href=\"/debug/ga/").append(st.addressText()).append("\">").append(esc(l.label())).append("</a>");
        if (!l.description().isEmpty()) {
            sb.append("<br><small>").append(esc(l.description())).append("</small>");
        }
        sb.append("</td><td>");
        if (sw != null) {
            sb.append(valueCell(sw.statusGa(), ctx.cache().get(sw.statusGa().address()).orElse(null)))
                    .append("</td><td>").append(control(sw.commandGa()));
        } else {
            sb.append("-</td><td>");
        }
        sb.append("</td>");
        if (dimColumns) {
            sb.append("<td>");
            if (dim != null) {
                sb.append(valueCell(dim.statusGa(), ctx.cache().get(dim.statusGa().address()).orElse(null)))
                        .append("</td><td>").append(control(dim.commandGa()));
            } else {
                sb.append("</td><td>");
            }
            sb.append("</td>");
        }
        sb.append("<td><span data-ga=\"").append(st.addressText()).append("\" data-show=\"time\">")
                .append(last == null ? "-" : Html.shortTime(last.timestamp(), ctx.zone())).append("</span></td></tr>\n");
        return sb.toString();
    }

    /**
     * Shows the value of a status address. DPT 1 shows "Ein" or "Aus".
     */
    static String valueCell(GaEntry e, Telegram last) {
        String ga = e.addressText();
        if (e.mainNumber() == 1) {
            Object v = last == null ? null : last.value().value();
            boolean on = v instanceof Long l && l == 1;
            boolean off = v instanceof Long l && l == 0;
            String text = on ? "Ein" : off ? "Aus" : last == null ? "-" : last.value().formatted();
            return "<span class=\"state" + (on ? " on" : off ? " off" : "") + "\" data-ga=\"" + ga
                    + "\" data-show=\"state\">" + esc(text) + "</span>";
        }
        return "<span data-ga=\"" + ga + "\" data-show=\"formatted\">"
                + esc(last == null ? "-" : last.value().formatted()) + "</span>";
    }

    /**
     * Makes the control for a switch address: two buttons for DPT 1, a number
     * field for DPT 5, a text field for all other types.
     */
    private static String control(GaEntry sw) {
        String ga = sw.addressText();
        String id = "in-" + ga.replace('/', '-');
        return switch (sw.mainNumber()) {
            case 1 ->
                "<button type=\"button\" data-put=\"" + ga + "\" data-value=\"1\">Ein</button> "
                + "<button type=\"button\" class=\"off\" data-put=\"" + ga + "\" data-value=\"0\">Aus</button>";
            case 5 ->
                "<input type=\"number\" id=\"" + id + "\" min=\"0\" max=\"" + ("5.001".equals(sw.dptId()) ? 100 : 255)
                + "\" step=\"1\" inputmode=\"numeric\" aria-label=\"Wert\"> "
                + "<button type=\"button\" data-put=\"" + ga + "\" data-input=\"" + id + "\">Setzen</button>";
            default ->
                "<input type=\"text\" id=\"" + id + "\" aria-label=\"Wert\"> "
                + "<button type=\"button\" data-put=\"" + ga + "\" data-input=\"" + id + "\">Setzen</button>";
        };
    }

    /**
     * All group addresses with the last value, sorted as in the ETS export.
     * A click on an address opens the debug page of the address.
     */
    static String groupAddresses(WebContext ctx) {
        StringBuilder sb = new StringBuilder(65536);
        sb.append("<p class=\"hint\">Ein Klick auf eine Adresse zeigt alle Telegramme an diese Adresse. ")
                .append("Ein Klick auf ein Gerät zeigt alle Telegramme dieses Geräts.</p>\n");
        for (GaCatalog.MainGroup main : ctx.catalog().mainGroups()) {
            sb.append("<section>\n<h2>").append(main.number()).append(' ').append(esc(main.name())).append("</h2>\n");
            for (GaCatalog.MiddleGroup middle : main.middleGroups()) {
                if (middle.entries().isEmpty()) {
                    continue;
                }
                sb.append("<h3>").append(main.number()).append('/').append(middle.number()).append(' ')
                        .append(esc(middle.name())).append("</h3>\n");
                sb.append(gaTableStart());
                for (GaEntry e : middle.entries()) {
                    sb.append(gaRow(ctx, e.address(), e));
                }
                sb.append("</tbody></table>\n");
            }
            sb.append("</section>\n");
        }
        List<Telegram> unknown = ctx.cache().all().stream()
                .filter(t -> t.entry() == null)
                .sorted(Comparator.comparingInt(t -> t.destination().getRawAddress()))
                .toList();
        if (!unknown.isEmpty()) {
            sb.append("<section>\n<h2>Adressen, die nicht in der ETS-Datei stehen</h2>\n")
                    .append("<p class=\"hint\">Diese Adressen haben Telegramme vom Bus bekommen.</p>\n")
                    .append(gaTableStart());
            for (Telegram t : unknown) {
                sb.append(gaRow(ctx, t.destination(), null));
            }
            sb.append("</tbody></table>\n</section>\n");
        }
        return Html.page("Gruppenadressen", "/ga", sb.toString(), true, ctx);
    }

    private static String gaTableStart() {
        return "<table class=\"ga\"><thead><tr><th>Adresse</th><th>Name</th><th>DPT</th><th>Wert</th><th>Zeit</th><th>Gerät</th></tr></thead><tbody>\n";
    }

    private static String gaRow(WebContext ctx, GroupAddress ga, GaEntry e) {
        Telegram last = ctx.cache().get(ga).orElse(null);
        String a = ga.toString();
        StringBuilder sb = new StringBuilder(512);
        sb.append("<tr><td><a href=\"/debug/ga/").append(a).append("\">").append(a).append("</a></td><td>");
        if (e != null) {
            sb.append(esc(e.name()));
            if (!e.description().isEmpty()) {
                sb.append("<br><small>").append(esc(e.description())).append("</small>");
            }
        }
        sb.append("</td><td>").append(e == null || !e.hasDpt() ? "-" : esc(e.dptId())).append("</td>");
        sb.append("<td><span data-ga=\"").append(a).append("\" data-show=\"formatted\">")
                .append(last == null ? "-" : esc(last.value().formatted())).append("</span></td>");
        sb.append("<td><span data-ga=\"").append(a).append("\" data-show=\"time\">")
                .append(last == null ? "-" : Html.shortTime(last.timestamp(), ctx.zone())).append("</span></td>");
        String src = last == null ? "" : last.source().toString();
        sb.append("<td><a data-ga=\"").append(a).append("\" data-show=\"source\" href=\"")
                .append(last == null ? "#" : "/debug/geraet/" + src).append("\">").append(last == null ? "-" : src).append("</a></td></tr>\n");
        return sb.toString();
    }

    /**
     * The addresses that are not part of a switch/status pair, with the
     * causes.
     */
    static String nonConformant(WebContext ctx, String sort, boolean ascending) {
        List<Pairing.NonConformant> list = new ArrayList<>(ctx.pairing().nonConformant());
        Comparator<Pairing.NonConformant> byGa = Comparator.comparingInt(n -> n.entry().address().getRawAddress());
        Comparator<Pairing.NonConformant> c = switch (sort == null ? "" : sort) {
            case "name" ->
                Comparator.comparing((Pairing.NonConformant n) -> n.entry().name()).thenComparing(byGa);
            case "grund" ->
                Comparator.comparing((Pairing.NonConformant n) -> reasons(n)).thenComparing(byGa);
            case "dpt" ->
                Comparator.comparing((Pairing.NonConformant n) -> n.entry().hasDpt() ? n.entry().dptId() : "").thenComparing(byGa);
            default ->
                byGa;
        };
        String activeSort = sort != null && List.of("name", "grund", "dpt").contains(sort) ? sort : "ga";
        list.sort(ascending ? c : c.reversed());

        Map<Pairing.Reason, Integer> counts = new EnumMap<>(Pairing.Reason.class);
        for (Pairing.NonConformant n : ctx.pairing().nonConformant()) {
            for (Pairing.Reason r : n.reasons()) {
                counts.merge(r, 1, Integer::sum);
            }
        }
        StringBuilder sb = new StringBuilder(65536);
        sb.append("<p class=\"hint\">Diese Adressen verwendet die <a href=\"/\">Übersicht</a> nicht automatisch. ")
                .append("Regeln (jeweils in derselben Mittelgruppe, der Text vor dem Zusatz ist gleich, beide Adressen haben einen DPT):</p>\n<ul>\n")
                .append("<li>Schalten: \"").append(esc(Pairing.SWITCH_SUFFIX.trim())).append("\" oder gleicher Name ohne Zusatz, dazu \"")
                .append(esc(Pairing.STATUS_SUFFIX.trim())).append("\"</li>\n")
                .append("<li>Dimmen (DPT 5): ").append(quoted(Pairing.DIM_SUFFIXES)).append(", dazu ")
                .append(quoted(Pairing.DIM_STATUS_SUFFIXES)).append("</li>\n</ul>\n");
        sb.append("<p>").append(list.size()).append(" von ").append(ctx.catalog().size()).append(" Adressen, ")
                .append(ctx.pairing().count(Pairing.Kind.SWITCH)).append(" Schalt-Paare, ")
                .append(ctx.pairing().count(Pairing.Kind.DIM)).append(" Dimmer-Paare.</p>\n<ul class=\"counts\">\n");
        for (Map.Entry<Pairing.Reason, Integer> e : counts.entrySet()) {
            sb.append("<li>").append(esc(e.getKey().text())).append(": ").append(e.getValue()).append("</li>\n");
        }
        sb.append("</ul>\n<table class=\"ga\"><thead><tr>");
        String base = "/nicht-konform?";
        sb.append(Html.sortHeader("Adresse", "ga", activeSort, ascending, base));
        sb.append("<th>Haupt- / Mittelgruppe</th>");
        sb.append(Html.sortHeader("Name", "name", activeSort, ascending, base));
        sb.append(Html.sortHeader("DPT", "dpt", activeSort, ascending, base));
        sb.append(Html.sortHeader("Grund", "grund", activeSort, ascending, base));
        sb.append("</tr></thead><tbody>\n");
        for (Pairing.NonConformant n : list) {
            GaEntry e = n.entry();
            sb.append("<tr><td><a href=\"/debug/ga/").append(e.addressText()).append("\">").append(e.addressText())
                    .append("</a></td><td>").append(esc(e.mainGroup())).append(" / ").append(esc(e.middleGroup()))
                    .append("</td><td>").append(esc(e.name())).append("</td><td>")
                    .append(e.hasDpt() ? esc(e.dptId()) : "-").append("</td><td>").append(esc(reasons(n)))
                    .append("</td></tr>\n");
        }
        sb.append("</tbody></table>\n");
        return Html.page("Nicht konform", "/nicht-konform", sb.toString(), false, ctx);
    }

    private static String reasons(Pairing.NonConformant n) {
        return n.reasons().stream().map(Pairing.Reason::text).collect(Collectors.joining(", "));
    }

    /**
     * The state of the service: KNX connection, database, counters.
     */
    static String status(WebContext ctx) {
        Duration up = Duration.between(ctx.started(), Instant.now());
        boolean dbOk = ctx.store().ping();
        StringBuilder sb = new StringBuilder(4096);
        sb.append("<table class=\"status\"><tbody>\n");
        row(sb, "KNX-Verbindung", ctx.bus().description());
        row(sb, "KNX verbunden", ctx.bus().isConnected() ? "ja" : "NEIN");
        row(sb, "Datenbank", ctx.dbUrl());
        row(sb, "Datenbank erreichbar", dbOk ? "ja" : "NEIN");
        row(sb, "Telegramme vom Bus", Long.toString(ctx.hub().received()));
        row(sb, "Telegramme gesendet (REST)", Long.toString(ctx.hub().sent()));
        row(sb, "Telegramme an Adressen, die nicht in der ETS-Datei stehen", Long.toString(ctx.hub().unknownAddress()));
        row(sb, "In die Datenbank geschrieben", Long.toString(ctx.dbWriter().written()));
        row(sb, "Warteschlange Datenbank", Integer.toString(ctx.dbWriter().queueSize()));
        row(sb, "Nicht geschrieben (Fehler)", Long.toString(ctx.dbWriter().failed()));
        row(sb, "Nicht geschrieben (Warteschlange voll)", Long.toString(ctx.dbWriter().dropped()));
        row(sb, "Aufbewahrung knx_log", ctx.retentionMonths() + " Monate");
        row(sb, "Adressen mit Wert im Speicher", Integer.toString(ctx.cache().size()));
        row(sb, "Live-Verbindungen (Browser)", Integer.toString(ctx.live().count()));
        row(sb, "ETS-Datei", ctx.gaFile());
        row(sb, "Gruppenadressen", ctx.catalog().size() + " (" + ctx.catalog().countWithDpt() + " mit DPT)");
        row(sb, "Paare Schalten/Status", Long.toString(ctx.pairing().count(Pairing.Kind.SWITCH)));
        row(sb, "Paare Dimmen/Dimmwert", Long.toString(ctx.pairing().count(Pairing.Kind.DIM)));
        row(sb, "Nicht konform", Integer.toString(ctx.pairing().nonConformant().size()));
        row(sb, "Gestartet", Html.time(ctx.started(), ctx.zone()));
        row(sb, "Laufzeit", up.toDays() + " Tage " + up.toHoursPart() + " Std. " + up.toMinutesPart() + " Min.");
        row(sb, "Version", ctx.version());
        row(sb, "Java", System.getProperty("java.vendor") + " " + System.getProperty("java.version"));
        sb.append("</tbody></table>\n");
        return Html.page("Status", "/status", sb.toString(), false, ctx);
    }

    private static void row(StringBuilder sb, String key, String value) {
        sb.append("<tr><th>").append(esc(key)).append("</th><td>").append(esc(value)).append("</td></tr>\n");
    }

    private static String quoted(List<String> suffixes) {
        return suffixes.stream().map(x -> "\"" + esc(x.trim()) + "\"").collect(Collectors.joining(" / "));
    }
}
