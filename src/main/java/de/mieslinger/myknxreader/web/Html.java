/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.web;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Helpers for the HTML pages. The pages are German, because the names in the
 * ETS export are German.
 */
public final class Html {

    private static final DateTimeFormatter FULL = DateTimeFormatter.ofPattern("dd.MM.yyyy HH:mm:ss");
    private static final DateTimeFormatter SHORT = DateTimeFormatter.ofPattern("dd.MM. HH:mm:ss");

    /** The navigation: path and German label. */
    private static final Map<String, String> NAV = new LinkedHashMap<>();

    static {
        NAV.put("/", "Übersicht");
        NAV.put("/ga", "Gruppenadressen");
        NAV.put("/nicht-konform", "Nicht konform");
        NAV.put("/geraete", "Geräte");
        NAV.put("/status", "Status");
    }

    private Html() {
    }

    /**
     * Escapes the characters &amp; &lt; &gt; " and ' for HTML text and HTML
     * attributes.
     *
     * @param s the text, can be null
     * @return the escaped text, empty for null
     */
    public static String esc(Object s) {
        if (s == null) {
            return "";
        }
        String t = s.toString();
        StringBuilder sb = new StringBuilder(t.length() + 16);
        for (int i = 0; i < t.length(); i++) {
            char c = t.charAt(i);
            switch (c) {
                case '&' ->
                    sb.append("&amp;");
                case '<' ->
                    sb.append("&lt;");
                case '>' ->
                    sb.append("&gt;");
                case '"' ->
                    sb.append("&quot;");
                case '\'' ->
                    sb.append("&#39;");
                default ->
                    sb.append(c);
            }
        }
        return sb.toString();
    }

    /**
     * @param s a URL parameter value
     * @return the value, encoded for a URL
     */
    public static String url(String s) {
        return URLEncoder.encode(s == null ? "" : s, StandardCharsets.UTF_8);
    }

    /**
     * @param ts the time, can be null
     * @param zone the time zone
     * @return for example "27.11.2026 10:15:30", or "-" for null
     */
    public static String time(Instant ts, ZoneId zone) {
        return ts == null ? "-" : FULL.format(ts.atZone(zone));
    }

    /**
     * @param ts the time, can be null
     * @param zone the time zone
     * @return for example "27.11. 10:15:30", or "-" for null. app.js uses the
     * same format.
     */
    public static String shortTime(Instant ts, ZoneId zone) {
        return ts == null ? "-" : SHORT.format(ts.atZone(zone));
    }

    /**
     * Makes a full page.
     *
     * @param title the title
     * @param activePath the path of the active navigation item
     * @param body the content of the page (HTML)
     * @param live true adds the live update script
     * @param ctx the parts of the service (version, time zone)
     * @return the page
     */
    public static String page(String title, String activePath, String body, boolean live, WebContext ctx) {
        StringBuilder sb = new StringBuilder(body.length() + 2048);
        sb.append("<!DOCTYPE html>\n<html lang=\"de\">\n<head>\n<meta charset=\"utf-8\">\n")
                .append("<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n")
                .append("<title>").append(esc(title)).append(" - KNX</title>\n")
                .append("<link rel=\"stylesheet\" href=\"/static/style.css\">\n");
        if (live) {
            sb.append("<script src=\"/static/app.js\" defer></script>\n");
        }
        sb.append("</head>\n<body>\n<header>\n<nav>");
        for (Map.Entry<String, String> n : NAV.entrySet()) {
            sb.append("<a href=\"").append(n.getKey()).append('"');
            if (n.getKey().equals(activePath)) {
                sb.append(" class=\"active\"");
            }
            sb.append('>').append(esc(n.getValue())).append("</a>");
        }
        sb.append("</nav>\n");
        if (live) {
            sb.append("<span id=\"live\" class=\"live off\" title=\"Live-Verbindung zum Server\">getrennt</span>\n");
        }
        sb.append("</header>\n<main>\n<h1>").append(esc(title)).append("</h1>\n");
        sb.append(body);
        sb.append("<p id=\"message\" class=\"message\" role=\"status\"></p>\n");
        sb.append("</main>\n<footer>knx-logger ").append(esc(ctx.version()))
                .append(" - Seite erzeugt ").append(time(Instant.now(), ctx.zone())).append("</footer>\n");
        sb.append("</body>\n</html>\n");
        return sb.toString();
    }

    /**
     * Makes a header cell with a sort link. A click on the active column
     * changes the direction.
     *
     * @param label the German label
     * @param key the sort key
     * @param activeKey the active sort key
     * @param ascending the active direction
     * @param baseUrl the URL without "sort" and "richtung", with "?" or "&amp;"
     * at the end
     * @return the HTML of the th element
     */
    public static String sortHeader(String label, String key, String activeKey, boolean ascending, String baseUrl) {
        boolean active = key.equals(activeKey);
        // A new column starts ascending, except the time (newest first).
        boolean nextAscending = active ? !ascending : !"zeit".equals(key);
        String cls = active ? (ascending ? " class=\"asc\"" : " class=\"desc\"") : "";
        return "<th><a" + cls + " href=\"" + esc(baseUrl + "sort=" + url(key) + "&richtung=" + (nextAscending ? "auf" : "ab"))
                + "\">" + esc(label) + "</a></th>";
    }
}
