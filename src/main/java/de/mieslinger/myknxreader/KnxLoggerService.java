/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader;

import de.mieslinger.myknxreader.db.DbConfig;
import de.mieslinger.myknxreader.db.DbWait;
import de.mieslinger.myknxreader.db.DbWriter;
import de.mieslinger.myknxreader.db.Schema;
import de.mieslinger.myknxreader.db.TelegramStore;
import de.mieslinger.myknxreader.ga.GaCatalog;
import de.mieslinger.myknxreader.ga.GaEntry;
import de.mieslinger.myknxreader.ga.GroupAddressFile;
import de.mieslinger.myknxreader.ga.Pairing;
import de.mieslinger.myknxreader.knx.DecodedValue;
import de.mieslinger.myknxreader.knx.DptCodec;
import de.mieslinger.myknxreader.knx.KnxBus;
import de.mieslinger.myknxreader.knx.Telegram;
import de.mieslinger.myknxreader.knx.TelegramHub;
import de.mieslinger.myknxreader.knx.ValueCache;
import de.mieslinger.myknxreader.log.Kv;
import de.mieslinger.myknxreader.web.Addresses;
import de.mieslinger.myknxreader.web.LiveEvents;
import de.mieslinger.myknxreader.web.TlsReloader;
import de.mieslinger.myknxreader.web.WebContext;
import de.mieslinger.myknxreader.web.WebServer;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tuwien.auto.calimero.IndividualAddress;

/**
 * Connects all parts of the service and starts them in this sequence:
 * <ol>
 * <li>read the ETS export and find the switch/status pairs</li>
 * <li>make or update the tables</li>
 * <li>fill the value cache from knx_log</li>
 * <li>start the database writer</li>
 * <li>start the HTTP server</li>
 * <li>connect to the KNX bus</li>
 * </ol>
 */
public final class KnxLoggerService implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(KnxLoggerService.class);

    private final KnxBus bus;
    private final DbWriter dbWriter;
    private final LiveEvents live;
    private final WebServer web;
    private final WebContext context;
    private final TlsReloader tls;
    private final CountDownLatch stopped = new CountDownLatch(1);

    private KnxLoggerService(KnxBus bus, DbWriter dbWriter, LiveEvents live, WebServer web, WebContext context,
            TlsReloader tls) {
        this.tls = tls;
        this.bus = bus;
        this.dbWriter = dbWriter;
        this.live = live;
        this.web = web;
        this.context = context;
    }

    /**
     * Starts the service.
     *
     * @param cfg the configuration
     * @param bus the KNX connection (not started)
     * @param onLinkLost the bus calls this function if the connection closes
     * @return the running service
     * @throws Exception if a part cannot start
     */
    public static KnxLoggerService start(Config cfg, KnxBus bus, Runnable onLinkLost) throws Exception {
        Instant started = Instant.now();
        ZoneId zone = ZoneId.systemDefault();

        GaCatalog catalog = GroupAddressFile.load(Path.of(cfg.gaFile), Charset.forName(cfg.gaCharset));
        Pairing.Result pairing = Pairing.analyze(catalog);
        logger.info(Kv.msg("The service read the group address file.", "file", cfg.gaFile,
                "addresses", catalog.size(), "with_dpt", catalog.countWithDpt(),
                "switch_pairs", pairing.count(Pairing.Kind.SWITCH), "dim_pairs", pairing.count(Pairing.Kind.DIM), "lights", pairing.lights().size(), "non_conformant", pairing.nonConformant().size()));

        // Examine the TLS files before the wait for the database. Thus an
        // incorrect file stops the start immediately.
        List<String> hosts = cfg.bindAddresses();
        TlsReloader tls = cfg.tlsEnabled() ? TlsReloader.create(Path.of(cfg.tlsCert), Path.of(cfg.tlsKey)) : null;

        DbConfig db = DbConfig.of(cfg.jdbcClass, cfg.jdbcUrl, cfg.dbUser, cfg.password());
        db.loadDriver();
        try {
            DbWait.await(db, Duration.ofSeconds(Math.max(0, cfg.dbWaitSeconds)));
            Schema.ensure(db);
        } catch (SQLException e) {
            logger.error(Kv.msg("The service cannot prepare the database.", "url", db.safeUrl(),
                    "error", e.getMessage(), "hint", DbConfig.hint(e)));
            throw e;
        }
        TelegramStore store = new TelegramStore(db);

        ValueCache cache = new ValueCache();
        TelegramHub hub = new TelegramHub();
        hub.subscribe(cache);
        fillCache(store, catalog, cache);

        DbWriter dbWriter = new DbWriter(db, cfg.retentionMonths);
        hub.subscribe(dbWriter);
        dbWriter.start();

        LiveEvents live = new LiveEvents(zone);
        hub.subscribe(live);

        String version = Optional.ofNullable(KnxLoggerService.class.getPackage().getImplementationVersion()).orElse("dev");
        WebContext ctx = new WebContext(catalog, pairing, cache, hub, live, bus, store, dbWriter,
                cfg.gaFile, db.safeUrl(), cfg.retentionMonths, started, version, zone);
        WebServer web;
        try {
            web = WebServer.start(hosts, cfg.httpPort, tls, ctx);
        } catch (Exception e) {
            dbWriter.stop();
            throw e;
        }

        if (tls != null) {
            tls.start();
        }
        KnxLoggerService service = new KnxLoggerService(bus, dbWriter, live, web, ctx, tls);
        try {
            bus.start(catalog, hub, onLinkLost);
        } catch (Exception e) {
            service.close();
            throw e;
        }
        logger.info(Kv.msg("The service is started.", "version", version, "http_port", web.port(),
                "knx", bus.description()));
        return service;
    }

    /**
     * Fills the cache with the last value of each group address from knx_log
     * (decision: no read requests on the bus at the start). Rows of version
     * 1.x have no data column. For these rows, Calimero reads the formatted
     * text.
     */
    private static void fillCache(TelegramStore store, GaCatalog catalog, ValueCache cache) {
        long start = System.currentTimeMillis();
        int loaded = 0;
        try {
            List<String> addresses = catalog.entries().stream().map(GaEntry::addressText).toList();
            for (TelegramStore.Row r : store.lastValues(addresses)) {
                Optional<GaEntry> e = Addresses.groupAddress(r.dst()).flatMap(catalog::get);
                Optional<IndividualAddress> src = Addresses.individualAddress(r.src());
                if (e.isEmpty() || src.isEmpty()) {
                    continue;
                }
                Optional<DecodedValue> v = decodeRow(e.get(), r);
                if (v.isPresent()) {
                    cache.accept(new Telegram(r.ts(), r.type(), src.get(), e.get().address(), e.get(), v.get(), false));
                    loaded++;
                }
            }
            logger.info(Kv.msg("The service filled the value cache from the database.", "values", loaded,
                    "duration_ms", System.currentTimeMillis() - start));
        } catch (SQLException e) {
            logger.warn(Kv.msg("The service cannot fill the value cache from the database.", "error", e.getMessage()));
        }
    }

    private static Optional<DecodedValue> decodeRow(GaEntry e, TelegramStore.Row r) {
        if (r.asdu() != null && !r.asdu().isEmpty()) {
            try {
                return Optional.of(DptCodec.decode(e, HexFormat.of().parseHex(r.asdu())));
            } catch (IllegalArgumentException ex) {
                return Optional.empty();
            }
        }
        if (!e.hasDpt()) {
            return Optional.empty();
        }
        return DptCodec.fromStoredText(e.dptId(), e.subtypeKnown(), r.value());
    }

    /**
     * @return the TCP port of the HTTP server
     */
    public int httpPort() {
        return web.port();
    }

    /**
     * @return the TCP ports of the web server, in the sequence of the bind
     * addresses
     */
    public List<Integer> httpPorts() {
        return web.ports();
    }

    /**
     * @return the TLS configuration, empty for HTTP
     */
    public Optional<TlsReloader> tls() {
        return Optional.ofNullable(tls);
    }

    /**
     * @return the parts of the service (tests)
     */
    public WebContext context() {
        return context;
    }

    /**
     * @return the database writer (tests)
     */
    public DbWriter dbWriter() {
        return dbWriter;
    }

    /**
     * Waits until the service stops.
     *
     * @throws InterruptedException if the thread is interrupted
     */
    public void await() throws InterruptedException {
        stopped.await();
    }

    @Override
    public void close() {
        bus.close();
        live.closeAll();
        web.close();
        if (tls != null) {
            tls.close();
        }
        dbWriter.stop();
        stopped.countDown();
    }
}
