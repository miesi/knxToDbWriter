/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.web;

import de.mieslinger.myknxreader.log.Kv;
import java.util.concurrent.Executors;
import org.eclipse.jetty.ee10.servlet.ServletContextHandler;
import org.eclipse.jetty.ee10.servlet.ServletHolder;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.util.thread.QueuedThreadPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The HTTP server (Jetty 12).
 */
public final class WebServer implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(WebServer.class);

    private final Server server;
    private final ServerConnector connector;

    private WebServer(Server server, ServerConnector connector) {
        this.server = server;
        this.connector = connector;
    }

    /**
     * Starts the HTTP server.
     *
     * @param host the bind address, for example "0.0.0.0" (all IPv4
     * addresses) or "127.0.0.1"
     * @param port the TCP port. 0 selects a free port (tests).
     * @param ctx the parts of the service
     * @return the running server
     * @throws Exception if the server cannot start, for example because the
     * port is in use
     */
    public static WebServer start(String host, int port, WebContext ctx) throws Exception {
        QueuedThreadPool pool = new QueuedThreadPool();
        pool.setName("http");
        // Each live connection (SSE) blocks one thread. Virtual threads make
        // this cheap.
        pool.setVirtualThreadsExecutor(Executors.newVirtualThreadPerTaskExecutor());
        Server server = new Server(pool);
        ServerConnector connector = new ServerConnector(server);
        connector.setHost(host);
        connector.setPort(port);
        server.addConnector(connector);

        ServletContextHandler context = new ServletContextHandler("/");
        context.addServlet(new ServletHolder("api", new ApiServlet(ctx)), "/api/*");
        context.addServlet(new ServletHolder("pages", new PageServlet(ctx)), "/");
        server.setHandler(context);
        server.setStopTimeout(2000);
        server.start();
        logger.info(Kv.msg("The HTTP server is started.", "host", host, "port", connector.getLocalPort()));
        return new WebServer(server, connector);
    }

    /**
     * @return the TCP port. With port 0 at the start, this is the selected
     * port.
     */
    public int port() {
        return connector.getLocalPort();
    }

    @Override
    public void close() {
        try {
            server.stop();
        } catch (Exception e) {
            logger.warn(Kv.msg("The HTTP server did not stop correctly.", "error", e.getMessage()));
        }
    }
}
