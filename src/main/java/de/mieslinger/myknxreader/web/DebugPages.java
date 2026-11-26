/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.web;

import static de.mieslinger.myknxreader.web.Html.esc;

import de.mieslinger.myknxreader.db.TelegramStore;
import de.mieslinger.myknxreader.ga.GaEntry;
import de.mieslinger.myknxreader.ga.Pairing;
import de.mieslinger.myknxreader.knx.Telegram;
import de.mieslinger.myknxreader.log.Kv;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tuwien.auto.calimero.GroupAddress;
import tuwien.auto.calimero.IndividualAddress;

/**
 * The debug pages. They read the table knx_log.
 * <ul>
 * <li>/debug/ga/1/0/9: who wrote which value to this group address, and
 * when</li>
 * <li>/debug/geraet/1.1.23: which telegrams this device sent</li>
 * <li>/geraete: all devices that sent telegrams</li>
 * </ul>
 * URL parameters: von, bis (format of the HTML field datetime-local, for
 * example 2026-11-27T02:00), limit, sort, richtung (auf or ab), and a filter
 * (geraet on the group address page, ga on the device page). The server sorts
 * the rows. A click on a column header changes the sequence. No JavaScript is
 * necessary.
 */
final class DebugPages {

    private static final Logger logger = LoggerFactory.getLogger(DebugPages.class);
    private static final DateTimeFormatter INPUT = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm");

    private DebugPages() {
    }

    /**
     * The parameters of a debug page.
     */
    private record Params(Instant from, Instant to, String fromText, String toText, int limit, String sort,
            boolean ascending, String filter, List<String> errors) {

        static Params of(HttpServletRequest req, String filterName, ZoneId zone) {
            List<String> errors = new ArrayList<>();
            String fromText = trim(req.getParameter("von"));
            String toText = trim(req.getParameter("bis"));
            Instant from = parseTime(fromText, zone, "von", errors);
            Instant to = parseTime(toText, zone, "bis", errors);
            int limit = TelegramStore.DEFAULT_LIMIT;
            String l = trim(req.getParameter("limit"));
            if (!l.isEmpty()) {
                try {
                    limit = Math.max(1, Math.min(TelegramStore.MAX_LIMIT, Integer.parseInt(l)));
                } catch (NumberFormatException e) {
                    errors.add("\"limit\" ist keine Zahl: " + l);
                }
            }
            String sort = trim(req.getParameter("sort"));
            if (!TelegramStore.sortKeys().contains(sort)) {
                sort = "zeit";
            }
            boolean asc = "auf".equals(req.getParameter("richtung"));
            return new Params(from, to, fromText, toText, limit, sort, asc, trim(req.getParameter(filterName)), errors);
        }

        /**
         * @return the URL parameters without sort and direction, for the
         * sort links
         */
        String baseQuery(String filterName) {
            StringBuilder sb = new StringBuilder();
            if (!fromText.isEmpty()) {
                sb.append("von=").append(Html.url(fromText)).append('&');
            }
            if (!toText.isEmpty()) {
                sb.append("bis=").append(Html.url(toText)).append('&');
            }
            if (limit != TelegramStore.DEFAULT_LIMIT) {
                sb.append("limit=").append(limit).append('&');
            }
            if (!filter.isEmpty()) {
                sb.append(filterName).append('=').append(Html.url(filter)).append('&');
            }
            return sb.toString();
        }
    }

    private static String trim(String s) {
        return s == null ? "" : s.trim();
    }

    private static Instant parseTime(String s, ZoneId zone, String name, List<String> errors) {
        if (s.isEmpty()) {
            return null;
        }
        try {
            return LocalDateTime.parse(s).atZone(zone).toInstant();
        } catch (DateTimeParseException e) {
            errors.add("\"" + name + "\" hat ein ungültiges Format: " + s + " (Beispiel: 2026-11-27T02:00)");
            return null;
        }
    }

    /**
     * The debug page of a group address.
     */
    static String groupAddress(WebContext ctx, GroupAddress ga, HttpServletRequest req) {
        ZoneId zone = ctx.zone();
        Params p = Params.of(req, "geraet", zone);
        GaEntry e = ctx.catalog().get(ga).orElse(null);
        Telegram last = ctx.cache().get(ga).orElse(null);
        String a = ga.toString();
        StringBuilder sb = new StringBuilder(65536);

        sb.append("<dl class=\"facts\">\n");
        if (e != null) {
            fact(sb, "Name", esc(e.name()));
            fact(sb, "Hauptgruppe / Mittelgruppe", esc(e.mainGroup() + " / " + e.middleGroup()));
            fact(sb, "Beschreibung", e.description().isEmpty() ? "-" : esc(e.description()));
            fact(sb, "DPT", e.hasDpt() ? esc(e.dptId()) + (e.subtypeKnown() ? "" : " (ETS: " + esc(e.dpst()) + ", ohne Untertyp)") : "-");
            Pairing.SwitchPair pair = ctx.pairing().pairByAddress().get(ga);
            if (pair != null) {
                GaEntry partner = pair.switchGa().address().equals(ga) ? pair.statusGa() : pair.switchGa();
                fact(sb, "Partner", "<a href=\"/debug/ga/" + partner.addressText() + "\">" + partner.addressText() + " "
                        + esc(partner.name()) + "</a>");
            }
        } else {
            fact(sb, "Name", "(nicht in der ETS-Datei)");
        }
        fact(sb, "Aktueller Wert", "<span data-ga=\"" + a + "\" data-show=\"formatted\">"
                + (last == null ? "-" : esc(last.value().formatted())) + "</span>");
        fact(sb, "Zuletzt", "<span data-ga=\"" + a + "\" data-show=\"time\">"
                + (last == null ? "-" : Html.shortTime(last.timestamp(), zone)) + "</span> von <a data-ga=\"" + a
                + "\" data-show=\"source\" href=\"" + (last == null ? "#" : "/debug/geraet/" + last.source()) + "\">"
                + (last == null ? "-" : last.source()) + "</a>");
        sb.append("</dl>\n");

        sb.append(form("/debug/ga/" + a, p, "geraet", "Nur Gerät", "z.B. 1.1.23", zone));
        errors(sb, p);
        String src = p.filter().isEmpty() ? null : p.filter();
        try {
            if (p.from() != null) {
                Optional<TelegramStore.Row> before = ctx.store().lastBefore(a, src, p.from());
                sb.append("<p class=\"before\">Letzter Wert vor ").append(Html.time(p.from(), zone)).append(": ");
                if (before.isPresent()) {
                    TelegramStore.Row r = before.get();
                    sb.append("<strong>").append(esc(r.value())).append("</strong> (").append(Html.time(r.ts(), zone))
                            .append(", ").append(esc(r.type().label())).append(" von ").append(deviceLink(r.src())).append(")");
                } else {
                    sb.append("keiner");
                }
                sb.append("</p>\n");
            }
            List<TelegramStore.Row> rows = ctx.store().find(new TelegramStore.Query(a, src, p.from(), p.to(),
                    p.sort(), p.ascending(), p.limit()));
            String base = "/debug/ga/" + a + "?" + p.baseQuery("geraet");
            sb.append("<table class=\"log\"><thead><tr>")
                    .append(Html.sortHeader("Zeit", "zeit", p.sort(), p.ascending(), base))
                    .append(Html.sortHeader("Typ", "typ", p.sort(), p.ascending(), base))
                    .append(Html.sortHeader("Gerät", "geraet", p.sort(), p.ascending(), base))
                    .append(Html.sortHeader("Wert", "wert", p.sort(), p.ascending(), base))
                    .append("<th>ASDU</th></tr></thead><tbody>\n");
            for (TelegramStore.Row r : rows) {
                sb.append("<tr><td>").append(Html.time(r.ts(), zone)).append("</td><td>").append(esc(r.type().label()))
                        .append("</td><td>").append(deviceLink(r.src())).append("</td><td>").append(esc(r.value()))
                        .append("</td><td><code>").append(esc(r.asdu())).append("</code></td></tr>\n");
            }
            sb.append("</tbody></table>\n");
            rowCount(sb, rows.size(), p.limit());
        } catch (SQLException ex) {
            dbError(sb, ex);
        }
        String title = a + (e == null ? "" : " " + e.name());
        return Html.page(title, "/ga", sb.toString(), true, ctx);
    }

    /**
     * The debug page of a device (individual address).
     */
    static String device(WebContext ctx, IndividualAddress ia, HttpServletRequest req) {
        ZoneId zone = ctx.zone();
        Params p = Params.of(req, "ga", zone);
        String d = ia.toString();
        StringBuilder sb = new StringBuilder(65536);
        sb.append("<p class=\"hint\">Telegramme, die das Gerät ").append(d).append(" gesendet hat.</p>\n");
        sb.append(form("/debug/geraet/" + d, p, "ga", "Nur Gruppenadresse", "z.B. 1/0/9", zone));
        errors(sb, p);
        String dst = p.filter().isEmpty() ? null : p.filter();
        try {
            List<TelegramStore.Row> rows = ctx.store().find(new TelegramStore.Query(dst, d, p.from(), p.to(),
                    p.sort(), p.ascending(), p.limit()));
            String base = "/debug/geraet/" + d + "?" + p.baseQuery("ga");
            sb.append("<table class=\"log\"><thead><tr>")
                    .append(Html.sortHeader("Zeit", "zeit", p.sort(), p.ascending(), base))
                    .append(Html.sortHeader("Typ", "typ", p.sort(), p.ascending(), base))
                    .append(Html.sortHeader("Gruppenadresse", "ga", p.sort(), p.ascending(), base))
                    .append(Html.sortHeader("Name", "name", p.sort(), p.ascending(), base))
                    .append(Html.sortHeader("Wert", "wert", p.sort(), p.ascending(), base))
                    .append("<th>ASDU</th></tr></thead><tbody>\n");
            for (TelegramStore.Row r : rows) {
                String name = Addresses.groupAddress(r.dst()).flatMap(g -> ctx.catalog().get(g)).map(GaEntry::name).orElse(r.desc());
                sb.append("<tr><td>").append(Html.time(r.ts(), zone)).append("</td><td>").append(esc(r.type().label()))
                        .append("</td><td><a href=\"/debug/ga/").append(esc(r.dst())).append("\">").append(esc(r.dst()))
                        .append("</a></td><td>").append(esc(name)).append("</td><td>").append(esc(r.value()))
                        .append("</td><td><code>").append(esc(r.asdu())).append("</code></td></tr>\n");
            }
            sb.append("</tbody></table>\n");
            rowCount(sb, rows.size(), p.limit());
        } catch (SQLException ex) {
            dbError(sb, ex);
        }
        return Html.page("Gerät " + d, "/geraete", sb.toString(), false, ctx);
    }

    /**
     * All devices that sent telegrams in the last days (URL parameter
     * "tage", default 7).
     */
    static String devices(WebContext ctx, HttpServletRequest req) {
        ZoneId zone = ctx.zone();
        int days = 7;
        String t = trim(req.getParameter("tage"));
        StringBuilder sb = new StringBuilder(16384);
        if (!t.isEmpty()) {
            try {
                days = Math.max(1, Math.min(400, Integer.parseInt(t)));
            } catch (NumberFormatException e) {
                sb.append("<p class=\"error\">\"tage\" ist keine Zahl: ").append(esc(t)).append("</p>\n");
            }
        }
        String sort = trim(req.getParameter("sort"));
        String activeSort = "anzahl".equals(sort) || "zuletzt".equals(sort) ? sort : "geraet";
        boolean asc = req.getParameter("richtung") == null || "auf".equals(req.getParameter("richtung"));
        sb.append("<form method=\"get\" action=\"/geraete\" class=\"filter\"><label>Letzte <input type=\"number\" name=\"tage\" min=\"1\" max=\"400\" value=\"")
                .append(days).append("\"> Tage</label> <button type=\"submit\">Anzeigen</button></form>\n");
        try {
            List<TelegramStore.Device> devices = new ArrayList<>(ctx.store().devices(Instant.now().minus(Duration.ofDays(days))));
            Comparator<TelegramStore.Device> c = switch (activeSort) {
                case "anzahl" ->
                    Comparator.comparingLong(TelegramStore.Device::count);
                case "zuletzt" ->
                    Comparator.comparing(TelegramStore.Device::last);
                default ->
                    Comparator.comparingInt(dev -> Addresses.individualAddress(dev.address())
                    .map(IndividualAddress::getRawAddress).orElse(Integer.MAX_VALUE));
            };
            devices.sort(asc ? c : c.reversed());
            String base = "/geraete?tage=" + days + "&";
            sb.append("<table class=\"log\"><thead><tr>")
                    .append(Html.sortHeader("Gerät", "geraet", activeSort, asc, base))
                    .append(Html.sortHeader("Telegramme", "anzahl", activeSort, asc, base))
                    .append(Html.sortHeader("Zuletzt", "zuletzt", activeSort, asc, base))
                    .append("</tr></thead><tbody>\n");
            for (TelegramStore.Device dev : devices) {
                sb.append("<tr><td>").append(deviceLink(dev.address())).append("</td><td>").append(dev.count())
                        .append("</td><td>").append(Html.time(dev.last(), zone)).append("</td></tr>\n");
            }
            sb.append("</tbody></table>\n<p>").append(devices.size()).append(" Geräte.</p>\n");
        } catch (SQLException ex) {
            dbError(sb, ex);
        }
        return Html.page("Geräte", "/geraete", sb.toString(), false, ctx);
    }

    private static String form(String action, Params p, String filterName, String filterLabel, String placeholder, ZoneId zone) {
        return "<form method=\"get\" action=\"" + esc(action) + "\" class=\"filter\">"
                + "<label>Von <input type=\"datetime-local\" name=\"von\" value=\"" + esc(p.fromText()) + "\"></label> "
                + "<label>Bis <input type=\"datetime-local\" name=\"bis\" value=\"" + esc(p.toText()) + "\"></label> "
                + "<label>" + esc(filterLabel) + " <input type=\"text\" name=\"" + filterName + "\" size=\"9\" placeholder=\""
                + esc(placeholder) + "\" value=\"" + esc(p.filter()) + "\"></label> "
                + "<label>Max. Zeilen <input type=\"number\" name=\"limit\" min=\"1\" max=\"" + TelegramStore.MAX_LIMIT
                + "\" value=\"" + p.limit() + "\"></label> "
                + "<input type=\"hidden\" name=\"sort\" value=\"" + esc(p.sort()) + "\">"
                + "<input type=\"hidden\" name=\"richtung\" value=\"" + (p.ascending() ? "auf" : "ab") + "\">"
                + "<button type=\"submit\">Anzeigen</button> "
                + "<a href=\"" + esc(action) + "?von=" + Html.url(INPUT.format(LocalDateTime.now(zone).truncatedTo(ChronoUnit.DAYS).minusDays(1)))
                + "\">seit gestern</a></form>\n";
    }

    private static void fact(StringBuilder sb, String key, String html) {
        sb.append("<dt>").append(esc(key)).append("</dt><dd>").append(html).append("</dd>\n");
    }

    private static void errors(StringBuilder sb, Params p) {
        for (String e : p.errors()) {
            sb.append("<p class=\"error\">").append(esc(e)).append("</p>\n");
        }
    }

    private static void rowCount(StringBuilder sb, int rows, int limit) {
        sb.append("<p>").append(rows).append(rows == 1 ? " Zeile" : " Zeilen");
        if (rows >= limit) {
            sb.append(" (Grenze erreicht, \"Max. Zeilen\" erhöhen oder den Zeitraum verkleinern)");
        }
        sb.append(".</p>\n");
    }

    private static String deviceLink(String ia) {
        return ia == null ? "-" : "<a href=\"/debug/geraet/" + esc(ia) + "\">" + esc(ia) + "</a>";
    }

    private static void dbError(StringBuilder sb, SQLException ex) {
        logger.warn(Kv.msg("A debug page cannot read the database.", "error", ex.getMessage()));
        sb.append("<p class=\"error\">Die Datenbank ist nicht erreichbar: ").append(esc(ex.getMessage())).append("</p>\n");
    }
}
