/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.web;

import de.mieslinger.myknxreader.ga.GaEntry;
import de.mieslinger.myknxreader.knx.DptCodec;
import de.mieslinger.myknxreader.knx.Telegram;
import de.mieslinger.myknxreader.knx.TelegramType;
import de.mieslinger.myknxreader.knx.ValueException;
import de.mieslinger.myknxreader.log.Kv;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tuwien.auto.calimero.GroupAddress;
import tuwien.auto.calimero.IndividualAddress;
import tuwien.auto.calimero.dptxlator.DPTXlator;

/**
 * The REST API under /api.
 * <ul>
 * <li>GET /api/ga: all group addresses with their last values</li>
 * <li>GET /api/ga/1 and GET /api/ga/1/0: the addresses of a main group or a
 * middle group</li>
 * <li>GET /api/ga/1/0/9: one group address</li>
 * <li>PUT /api/ga/1/0/9 with {"value": 1}: sends a GroupValueWrite. The
 * answer is 202 (Accepted), because KNX does not confirm that the actuator
 * did the action. The status address shows the new state.</li>
 * <li>GET /api/events: Server-Sent Events, one event "telegram" for each
 * telegram with a value</li>
 * </ul>
 */
public final class ApiServlet extends HttpServlet {

    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(ApiServlet.class);
    private static final Duration KEEPALIVE = Duration.ofSeconds(15);

    private final transient WebContext ctx;

    /**
     * @param ctx the parts of the service
     */
    public ApiServlet(WebContext ctx) {
        this.ctx = ctx;
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String path = req.getPathInfo() == null ? "" : req.getPathInfo();
        if (path.equals("/events")) {
            events(resp);
            return;
        }
        if (path.equals("/ga") || path.equals("/ga/")) {
            list(resp, -1, -1);
            return;
        }
        if (!path.startsWith("/ga/")) {
            send(resp, 404, Json.error("Unbekannter Pfad. Pfade: /api/ga, /api/ga/1/0/9, /api/events"));
            return;
        }
        String[] parts = path.substring(4).split("/");
        try {
            if (parts.length == 1) {
                list(resp, Integer.parseInt(parts[0]), -1);
                return;
            }
            if (parts.length == 2) {
                list(resp, Integer.parseInt(parts[0]), Integer.parseInt(parts[1]));
                return;
            }
        } catch (NumberFormatException e) {
            send(resp, 400, Json.error("Ungültige Gruppenadresse: " + path.substring(4)));
            return;
        }
        Optional<GroupAddress> ga = Addresses.groupAddress(path.substring(4));
        if (ga.isEmpty()) {
            send(resp, 400, Json.error("Ungültige Gruppenadresse: " + path.substring(4)));
            return;
        }
        GaEntry entry = ctx.catalog().get(ga.get()).orElse(null);
        Telegram last = ctx.cache().get(ga.get()).orElse(null);
        if (entry == null && last == null) {
            send(resp, 404, Json.error("Die Gruppenadresse " + ga.get() + " steht nicht in der ETS-Datei"));
            return;
        }
        send(resp, 200, Json.groupAddress(ga.get(), entry, last, ctx.zone()));
    }

    private void list(HttpServletResponse resp, int main, int middle) throws IOException {
        List<Map<String, Object>> result = new ArrayList<>();
        Set<GroupAddress> listed = new HashSet<>();
        for (GaEntry e : ctx.catalog().entries()) {
            if (matches(e.address(), main, middle)) {
                result.add(Json.groupAddress(e.address(), e, ctx.cache().get(e.address()).orElse(null), ctx.zone()));
                listed.add(e.address());
            }
        }
        // Addresses that are not in the ETS export, but have a value from the
        // bus.
        ctx.cache().all().stream()
                .filter(t -> !listed.contains(t.destination()) && matches(t.destination(), main, middle))
                .sorted((a, b) -> Integer.compare(a.destination().getRawAddress(), b.destination().getRawAddress()))
                .forEach(t -> result.add(Json.groupAddress(t.destination(), null, t, ctx.zone())));
        send(resp, 200, result);
    }

    private static boolean matches(GroupAddress ga, int main, int middle) {
        return (main < 0 || ga.getMainGroup() == main) && (middle < 0 || ga.getMiddleGroup() == middle);
    }

    @Override
    protected void doPut(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String path = req.getPathInfo() == null ? "" : req.getPathInfo();
        Optional<GroupAddress> oga = path.startsWith("/ga/") ? Addresses.groupAddress(path.substring(4)) : Optional.empty();
        if (oga.isEmpty()) {
            send(resp, 404, Json.error("PUT ist nur auf /api/ga/<Hauptgruppe>/<Mittelgruppe>/<Untergruppe> möglich"));
            return;
        }
        GroupAddress ga = oga.get();
        Optional<GaEntry> oe = ctx.catalog().get(ga);
        if (oe.isEmpty()) {
            send(resp, 404, Json.error("Die Gruppenadresse " + ga + " steht nicht in der ETS-Datei"));
            return;
        }
        GaEntry entry = oe.get();
        if (!entry.hasDpt()) {
            send(resp, 409, Json.error("Die Gruppenadresse " + ga
                    + " hat keinen Datenpunkttyp (DPT) in der ETS-Datei. Ohne DPT kann der Dienst den Wert nicht umwandeln."));
            return;
        }
        Object value;
        try {
            JsonNode body = Json.MAPPER.readTree(req.getInputStream());
            if (body == null || !body.isObject() || body.get("value") == null) {
                send(resp, 400, Json.error("Der Inhalt muss ein JSON-Objekt mit \"value\" sein. Beispiel: {\"value\": 1}"));
                return;
            }
            value = toJava(body.get("value"));
        } catch (JacksonException e) {
            send(resp, 400, Json.error("Ungültiges JSON: " + e.getOriginalMessage()));
            return;
        }
        DPTXlator data;
        try {
            data = DptCodec.encode(entry.dptId(), value);
        } catch (ValueException e) {
            send(resp, 400, Json.error(e.getMessage()));
            return;
        }
        if (!ctx.bus().isConnected()) {
            send(resp, 503, Json.error("Keine Verbindung zum KNX-Bus"));
            return;
        }
        IndividualAddress source;
        try {
            source = ctx.bus().write(ga, data);
        } catch (Exception e) {
            logger.warn(Kv.msg("The service cannot send a telegram.", "dst", ga, "error", e.getMessage()));
            send(resp, 502, Json.error("Senden fehlgeschlagen: " + e.getMessage()));
            return;
        }
        // The bus does not give own telegrams to the listener. This telegram
        // goes into the log, the cache and the live connections.
        Telegram sent = new Telegram(Instant.now(), TelegramType.WRITE, source, ga, entry,
                DptCodec.decode(entry, data.getData()), true);
        ctx.hub().accept(sent);
        logger.info(Kv.msg("The service sent a telegram.", "dst", ga, "dpt", entry.dptId(),
                "value", sent.value().formatted(), "asdu", sent.value().asdu(), "remote", req.getRemoteAddr()));
        send(resp, 202, Json.groupAddress(ga, entry, sent, ctx.zone()));
    }

    /**
     * Converts a JSON value to Boolean, Number or String.
     */
    private static Object toJava(JsonNode n) {
        if (n.isBoolean()) {
            return n.booleanValue();
        }
        if (n.isNumber()) {
            return n.numberValue();
        }
        if (n.isNull()) {
            return null;
        }
        if (n.isString()) {
            return n.stringValue();
        }
        return n.toString();
    }

    /**
     * Sends Server-Sent Events until the client closes the connection.
     */
    private void events(HttpServletResponse resp) throws IOException {
        resp.setStatus(200);
        resp.setContentType("text/event-stream");
        resp.setCharacterEncoding("UTF-8");
        resp.setHeader("Cache-Control", "no-cache");
        ServletOutputStream out = resp.getOutputStream();
        // retry: the browser connects again after 5 seconds.
        write(out, "retry: 5000\n\n");
        try (LiveEvents.Client client = ctx.live().open()) {
            while (!client.isClosed()) {
                String json = client.poll(KEEPALIVE);
                if (json != null) {
                    write(out, "event: telegram\ndata: " + json + "\n\n");
                } else if (!client.isClosed()) {
                    // A comment line keeps the connection open and finds
                    // closed connections.
                    write(out, ": keepalive\n\n");
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException e) {
            // The browser closed the connection.
        }
    }

    private static void write(ServletOutputStream out, String s) throws IOException {
        out.write(s.getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    private static void send(HttpServletResponse resp, int status, Object body) throws IOException {
        byte[] json = Json.write(body).getBytes(StandardCharsets.UTF_8);
        resp.setStatus(status);
        resp.setContentType("application/json");
        resp.setCharacterEncoding("UTF-8");
        resp.setContentLength(json.length);
        resp.getOutputStream().write(json);
    }
}
