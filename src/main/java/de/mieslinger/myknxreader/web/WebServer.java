/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.web;

import de.mieslinger.myknxreader.log.Kv;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import org.eclipse.jetty.ee10.servlet.ServletContextHandler;
import org.eclipse.jetty.ee10.servlet.ServletHolder;
import org.eclipse.jetty.http.HttpVersion;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.SecureRequestCustomizer;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.util.thread.QueuedThreadPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The web server (Jetty 12): HTTP, or HTTPS only if a {@link TlsReloader} is
 * given. One connector for each bind address, all on the same port.
 */
public final class WebServer implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(WebServer.class);

    private final Server server;
    private final List<ServerConnector> connectors;

    private WebServer(Server server, List<ServerConnector> connectors) {
        this.server = server;
        this.connectors = connectors;
    }

    /**
     * Starts the web server.
     *
     * @param hosts the bind addresses, for example "0.0.0.0" (all IPv4
     * addresses), "127.0.0.1" or "::1"
     * @param port the TCP port. 0 selects a free port for each address
     * (tests).
     * @param tls the TLS configuration, or null for HTTP
     * @param ctx the parts of the service
     * @return the running server
     * @throws Exception if the server cannot start, for example because the
     * port is in use
     */
    public static WebServer start(List<String> hosts, int port, TlsReloader tls, WebContext ctx) throws Exception {
        QueuedThreadPool pool = new QueuedThreadPool();
        pool.setName("http");
        // Each live connection (SSE) blocks one thread. Virtual threads make
        // this cheap.
        pool.setVirtualThreadsExecutor(Executors.newVirtualThreadPerTaskExecutor());
        Server server = new Server(pool);
        List<ServerConnector> connectors = new ArrayList<>();
        for (String host : hosts) {
            ServerConnector connector;
            if (tls == null) {
                connector = new ServerConnector(server);
            } else {
                HttpConfiguration https = new HttpConfiguration();
                // The request knows that it came through TLS.
                https.addCustomizer(new SecureRequestCustomizer());
                connector = new ServerConnector(server,
                        new SslConnectionFactory(tls.factory(), HttpVersion.HTTP_1_1.asString()),
                        new HttpConnectionFactory(https));
            }
            connector.setHost(host);
            connector.setPort(port);
            server.addConnector(connector);
            connectors.add(connector);
        }

        ServletContextHandler context = new ServletContextHandler("/");
        context.addServlet(new ServletHolder("api", new ApiServlet(ctx)), "/api/*");
        context.addServlet(new ServletHolder("pages", new PageServlet(ctx)), "/");
        server.setHandler(context);
        server.setStopTimeout(2000);
        server.start();
        for (ServerConnector c : connectors) {
            logger.info(Kv.msg("The web server is started.", "host", c.getHost(), "port", c.getLocalPort(),
                    "protocol", tls == null ? "http" : "https"));
        }
        return new WebServer(server, List.copyOf(connectors));
    }

    /**
     * @return the TCP port of the first bind address. With port 0 at the
     * start, this is the selected port.
     */
    public int port() {
        return connectors.get(0).getLocalPort();
    }

    /**
     * @return the TCP ports, in the sequence of the bind addresses
     */
    public List<Integer> ports() {
        return connectors.stream().map(ServerConnector::getLocalPort).toList();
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
