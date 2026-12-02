/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.web;

import de.mieslinger.myknxreader.log.Kv;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Gives the TLS certificate to Jetty, and changes it without a restart.
 * <p>
 * certbot renews the certificate. The deploy hook of the RPM copies the new
 * files. Each minute, this class compares the time of change and the size of
 * the two files with the last values. If they changed, it reads the files
 * and gives the new key store to Jetty. New connections use the new
 * certificate. If the files are not correct (for example, the hook copied
 * only one file at that time), the old certificate stays, and the next check
 * reads the files again.
 */
public final class TlsReloader implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(TlsReloader.class);

    /** The time between two checks of the files. */
    public static final Duration INTERVAL = Duration.ofMinutes(1);

    private final Path certFile;
    private final Path keyFile;
    private final SslContextFactory.Server factory;
    private String lastState;
    private ScheduledExecutorService timer;

    private TlsReloader(Path certFile, Path keyFile, SslContextFactory.Server factory, String state) {
        this.certFile = certFile;
        this.keyFile = keyFile;
        this.factory = factory;
        this.lastState = state;
    }

    /**
     * Reads the files and makes the TLS configuration for Jetty.
     *
     * @param certFile the certificate chain (PEM)
     * @param keyFile the private key (PEM, PKCS#8)
     * @return the reloader with the Jetty configuration
     * @throws IOException if a file is not readable
     * @throws GeneralSecurityException if the content is not correct
     */
    public static TlsReloader create(Path certFile, Path keyFile) throws IOException, GeneralSecurityException {
        String state = state(certFile, keyFile);
        PemKeys.Loaded loaded = PemKeys.load(certFile, keyFile);
        SslContextFactory.Server f = new SslContextFactory.Server();
        configure(f, loaded);
        logCertificate("The service uses the TLS certificate.", loaded);
        return new TlsReloader(certFile, keyFile, f, state);
    }

    private static void configure(SslContextFactory f, PemKeys.Loaded loaded) {
        f.setKeyStore(loaded.keyStore());
        f.setKeyStorePassword(new String(PemKeys.PASSWORD));
        f.setKeyManagerPassword(new String(PemKeys.PASSWORD));
        f.setCertAlias(PemKeys.ALIAS);
    }

    private static void logCertificate(String text, PemKeys.Loaded loaded) {
        logger.info(Kv.msg(text, "subject", loaded.certificate().getSubjectX500Principal().getName(),
                "not_after", loaded.certificate().getNotAfter().toInstant(),
                "serial", loaded.certificate().getSerialNumber().toString(16)));
    }

    /**
     * @return the Jetty configuration
     */
    public SslContextFactory.Server factory() {
        return factory;
    }

    /**
     * Starts the check each minute.
     */
    public synchronized void start() {
        if (timer != null) {
            return;
        }
        timer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "tls-reload");
            t.setDaemon(true);
            return t;
        });
        long s = INTERVAL.toSeconds();
        timer.scheduleWithFixedDelay(this::checkNow, s, s, TimeUnit.SECONDS);
    }

    /**
     * Examines the files one time. The timer calls this method each minute.
     *
     * @return true if the service uses a new certificate now
     */
    public synchronized boolean checkNow() {
        String state;
        try {
            state = state(certFile, keyFile);
        } catch (IOException e) {
            logger.warn(Kv.msg("The service cannot read the TLS files. It keeps the old certificate.",
                    "cert", certFile, "key", keyFile, "error", e.getMessage()));
            return false;
        }
        if (state.equals(lastState)) {
            return false;
        }
        try {
            PemKeys.Loaded loaded = PemKeys.load(certFile, keyFile);
            factory.reload(f -> configure(f, loaded));
            lastState = state;
            logCertificate("The service uses a new TLS certificate.", loaded);
            return true;
        } catch (Exception e) {
            // lastState does not change. Thus the next check tries again.
            logger.warn(Kv.msg("The new TLS files are not correct. The service keeps the old certificate.",
                    "cert", certFile, "key", keyFile, "error", e.getMessage()));
            return false;
        }
    }

    private static String state(Path cert, Path key) throws IOException {
        return Files.getLastModifiedTime(cert).toMillis() + "/" + Files.size(cert) + "/"
                + Files.getLastModifiedTime(key).toMillis() + "/" + Files.size(key);
    }

    @Override
    public synchronized void close() {
        if (timer != null) {
            timer.shutdownNow();
            timer = null;
        }
    }
}
