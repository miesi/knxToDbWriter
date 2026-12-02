/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import de.mieslinger.myknxreader.web.TlsReloader;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Instant;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.io.TempDir;

/**
 * HTTPS with -tc and -tk: no HTTP on the port, two bind addresses, and the
 * change of the certificate without a restart.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class TlsIT {

    @TempDir
    static Path tmp;

    private static KnxLoggerService service;
    private static Path cert;
    private static Path key;
    private static SSLContext trustBoth;

    private static Path resource(String name) throws Exception {
        return Path.of(TlsIT.class.getResource("/tls/" + name).toURI());
    }

    private static X509Certificate read(String name) throws Exception {
        try (InputStream in = Files.newInputStream(resource(name))) {
            return (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(in);
        }
    }

    /** Copies a certificate and a key into the files of the service. */
    private static void install(String certName, String keyName, Instant mtime) throws Exception {
        Files.copy(resource(certName), cert, StandardCopyOption.REPLACE_EXISTING);
        Files.copy(resource(keyName), key, StandardCopyOption.REPLACE_EXISTING);
        // The file time must change also on a fast file system.
        Files.setLastModifiedTime(cert, FileTime.from(mtime));
        Files.setLastModifiedTime(key, FileTime.from(mtime));
    }

    @BeforeAll
    static void start() throws Exception {
        TestDb.reset();
        cert = tmp.resolve("fullchain.pem");
        key = tmp.resolve("privkey.pem");
        install("rsa-cert.pem", "rsa-key.pem", Instant.now().minusSeconds(60));

        KeyStore trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("rsa", read("rsa-cert.pem"));
        trust.setCertificateEntry("ec", read("ec-cert.pem"));
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(trust);
        trustBoth = SSLContext.getInstance("TLS");
        trustBoth.init(null, tmf.getTrustManagers(), null);

        Config cfg = ServiceIT.config(tmp);
        cfg.httpBind = "127.0.0.1,::1";
        cfg.tlsCert = cert.toString();
        cfg.tlsKey = key.toString();
        service = KnxLoggerService.start(cfg, new FakeBus(), () -> {
        });
    }

    @AfterAll
    static void stop() {
        if (service != null) {
            service.close();
        }
    }

    /** A new client for each request, thus each request makes a new TLS handshake. */
    private static HttpResponse<String> get(String host, int port, String path) throws Exception {
        HttpClient c = HttpClient.newBuilder().sslContext(trustBoth).build();
        return c.send(HttpRequest.newBuilder(URI.create("https://" + host + ":" + port + path)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static BigInteger servedSerial() throws Exception {
        HttpResponse<String> r = get("localhost", service.httpPort(), "/api/ga/1/0/1");
        assertEquals(200, r.statusCode());
        return ((X509Certificate) r.sslSession().orElseThrow().getPeerCertificates()[0]).getSerialNumber();
    }

    @Test
    @Order(1)
    void httpsGivesTheApi() throws Exception {
        HttpResponse<String> r = get("localhost", service.httpPort(), "/api/ga/1/0/1");
        assertEquals(200, r.statusCode());
        assertTrue(r.body().contains("\"groupAddress\":\"1/0/1\""), r.body());
        assertEquals(read("rsa-cert.pem").getSerialNumber(), servedSerial());
        assertEquals(200, get("localhost", service.httpPort(), "/").statusCode());
    }

    @Test
    @Order(2)
    void noPlainHttpOnThePort() {
        HttpClient plain = HttpClient.newHttpClient();
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + service.httpPort() + "/api/ga/1/0/1")).build();
        try {
            HttpResponse<String> r = plain.send(req, HttpResponse.BodyHandlers.ofString());
            assertNotEquals(200, r.statusCode());
        } catch (IOException | InterruptedException e) {
            // correct: the server does not speak HTTP on this port
        }
    }

    @Test
    @Order(3)
    void eachBindAddressHasAConnector() throws Exception {
        assertEquals(2, service.httpPorts().size());
        int v6 = service.httpPorts().get(1);
        assertEquals(200, get("[::1]", v6, "/api/ga/1/0/1").statusCode());
    }

    @Test
    @Order(4)
    void unchangedFilesGiveNoReload() throws Exception {
        TlsReloader tls = service.tls().orElseThrow();
        assertFalse(tls.checkNow());
    }

    @Test
    @Order(5)
    void newCertificateWithoutRestart() throws Exception {
        TlsReloader tls = service.tls().orElseThrow();
        install("ec-cert.pem", "ec-key.pem", Instant.now());
        assertTrue(tls.checkNow());
        assertEquals(read("ec-cert.pem").getSerialNumber(), servedSerial());
    }

    @Test
    @Order(6)
    void incorrectFilesKeepTheOldCertificate() throws Exception {
        TlsReloader tls = service.tls().orElseThrow();
        // The key does not agree with the certificate, as during a copy of
        // the two files.
        install("rsa-cert.pem", "ec-key.pem", Instant.now().plusSeconds(10));
        assertFalse(tls.checkNow());
        assertEquals(read("ec-cert.pem").getSerialNumber(), servedSerial());
        // The next check reads the files again, because they changed.
        install("rsa-cert.pem", "rsa-key.pem", Instant.now().plusSeconds(20));
        assertTrue(tls.checkNow());
        assertEquals(read("rsa-cert.pem").getSerialNumber(), servedSerial());
    }

    @Test
    @Order(7)
    void incorrectFilesAtTheStartStopTheStart() throws Exception {
        Path t = Files.createTempDirectory(tmp, "bad");
        Config cfg = ServiceIT.config(t);
        cfg.tlsCert = resource("rsa-cert.pem").toString();
        cfg.tlsKey = resource("ec-key.pem").toString();
        assertThrows(Exception.class, () -> KnxLoggerService.start(cfg, new FakeBus(), () -> {
        }));
    }
}
