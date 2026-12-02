/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.web;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PemKeysTest {

    static Path tls(String name) {
        try {
            return Path.of(PemKeysTest.class.getResource("/tls/" + name).toURI());
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void readsRsaCertificateAndKey() throws Exception {
        PemKeys.Loaded l = PemKeys.load(tls("rsa-cert.pem"), tls("rsa-key.pem"));
        assertEquals("CN=localhost", l.certificate().getSubjectX500Principal().getName());
        KeyStore ks = l.keyStore();
        assertTrue(ks.isKeyEntry(PemKeys.ALIAS));
        assertEquals("RSA", ks.getKey(PemKeys.ALIAS, PemKeys.PASSWORD).getAlgorithm());
    }

    @Test
    void readsEcCertificateAndKey() throws Exception {
        PemKeys.Loaded l = PemKeys.load(tls("ec-cert.pem"), tls("ec-key.pem"));
        assertEquals("EC", l.keyStore().getKey(PemKeys.ALIAS, PemKeys.PASSWORD).getAlgorithm());
    }

    @Test
    void keepsTheChain(@TempDir Path tmp) throws Exception {
        // a file with two certificates, as fullchain.pem
        Path chain = tmp.resolve("fullchain.pem");
        Files.writeString(chain, Files.readString(tls("rsa-cert.pem")) + Files.readString(tls("ec-cert.pem")));
        PemKeys.Loaded l = PemKeys.load(chain, tls("rsa-key.pem"));
        assertEquals(2, l.keyStore().getCertificateChain(PemKeys.ALIAS).length);
    }

    @Test
    void refusesAKeyOfADifferentCertificate() {
        GeneralSecurityException e = assertThrows(GeneralSecurityException.class,
                () -> PemKeys.load(tls("rsa-cert.pem"), tls("ec-key.pem")));
        assertTrue(e.getMessage().contains("not the key of the certificate"), e.getMessage());
    }

    @Test
    void refusesPkcs1() {
        GeneralSecurityException e = assertThrows(GeneralSecurityException.class,
                () -> PemKeys.load(tls("rsa-cert.pem"), tls("rsa-key-pkcs1.pem")));
        assertTrue(e.getMessage().contains("PKCS#8"), e.getMessage());
    }

    @Test
    void refusesAFileWithoutCertificate() {
        assertThrows(GeneralSecurityException.class, () -> PemKeys.load(tls("rsa-key.pem"), tls("rsa-key.pem")));
    }

    @Test
    void missingFile(@TempDir Path tmp) {
        assertThrows(IOException.class, () -> PemKeys.load(tmp.resolve("no.pem"), tls("rsa-key.pem")));
    }
}
