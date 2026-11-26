/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.web;

import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import tuwien.auto.calimero.GroupAddress;
import tuwien.auto.calimero.IndividualAddress;

/**
 * The HTML pages and the static files (/static/app.js, /static/style.css).
 */
public final class PageServlet extends HttpServlet {

    private static final long serialVersionUID = 1L;

    private final transient WebContext ctx;

    /**
     * @param ctx the parts of the service
     */
    public PageServlet(WebContext ctx) {
        this.ctx = ctx;
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String path = req.getServletPath() + (req.getPathInfo() == null ? "" : req.getPathInfo());
        switch (path) {
            case "/", "" -> {
                html(resp, 200, Pages.overview(ctx));
                return;
            }
            case "/ga" -> {
                html(resp, 200, Pages.groupAddresses(ctx));
                return;
            }
            case "/nicht-konform" -> {
                html(resp, 200, Pages.nonConformant(ctx, req.getParameter("sort"),
                        !"ab".equals(req.getParameter("richtung"))));
                return;
            }
            case "/geraete" -> {
                html(resp, 200, DebugPages.devices(ctx, req));
                return;
            }
            case "/status" -> {
                html(resp, 200, Pages.status(ctx));
                return;
            }
            case "/search" -> {
                searchRedirect(req, resp);
                return;
            }
            case "/static/app.js" -> {
                resource(resp, "/static/app.js", "text/javascript");
                return;
            }
            case "/static/style.css" -> {
                resource(resp, "/static/style.css", "text/css");
                return;
            }
            default -> {
                // continue below
            }
        }
        if (path.startsWith("/debug/ga/")) {
            Optional<GroupAddress> ga = Addresses.groupAddress(path.substring("/debug/ga/".length()));
            if (ga.isPresent()) {
                html(resp, 200, DebugPages.groupAddress(ctx, ga.get(), req));
                return;
            }
        } else if (path.startsWith("/debug/geraet/")) {
            Optional<IndividualAddress> ia = Addresses.individualAddress(path.substring("/debug/geraet/".length()));
            if (ia.isPresent()) {
                html(resp, 200, DebugPages.device(ctx, ia.get(), req));
                return;
            }
        }
        html(resp, 404, Html.page("Nicht gefunden", "", "<p>Diese Seite gibt es nicht: <code>" + Html.esc(path)
                + "</code></p>\n", false, ctx));
    }

    /**
     * Version 1.x had the page /search?src_addr=...&amp;dst_addr=.... The new
     * debug pages replace it.
     */
    private static void searchRedirect(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        Optional<GroupAddress> dst = Addresses.groupAddress(req.getParameter("dst_addr"));
        Optional<IndividualAddress> src = Addresses.individualAddress(req.getParameter("src_addr"));
        String target;
        if (dst.isPresent()) {
            target = "/debug/ga/" + dst.get() + src.map(s -> "?geraet=" + s).orElse("");
        } else if (src.isPresent()) {
            target = "/debug/geraet/" + src.get();
        } else {
            target = "/ga";
        }
        resp.setStatus(301);
        resp.setHeader("Location", target);
    }

    private static void resource(HttpServletResponse resp, String name, String contentType) throws IOException {
        try (InputStream in = PageServlet.class.getResourceAsStream(name)) {
            if (in == null) {
                resp.sendError(404);
                return;
            }
            byte[] data = in.readAllBytes();
            resp.setStatus(200);
            resp.setContentType(contentType);
            resp.setCharacterEncoding("UTF-8");
            resp.setHeader("Cache-Control", "no-cache");
            resp.setContentLength(data.length);
            resp.getOutputStream().write(data);
        }
    }

    private static void html(HttpServletResponse resp, int status, String page) throws IOException {
        byte[] data = page.getBytes(StandardCharsets.UTF_8);
        resp.setStatus(status);
        resp.setContentType("text/html");
        resp.setCharacterEncoding("UTF-8");
        resp.setHeader("Cache-Control", "no-store");
        resp.setContentLength(data.length);
        resp.getOutputStream().write(data);
    }
}
