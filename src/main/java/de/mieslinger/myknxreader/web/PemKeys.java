/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.web;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.InvalidKeySpecException;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Reads a TLS certificate chain and a private key from PEM files, as certbot
 * writes them (fullchain.pem, privkey.pem), and makes a key store for Jetty.
 * No conversion with openssl and no key store file are necessary.
 */
public final class PemKeys {

    /** The alias of the key in the key store. */
    public static final String ALIAS = "server";
    /**
     * The password of the key store. The key store is only in memory. Thus
     * the password protects nothing, but the key store API needs one.
     */
    public static final char[] PASSWORD = "knx-logger".toCharArray();

    private static final Pattern PKCS8 = Pattern.compile(
            "-----BEGIN PRIVATE KEY-----([A-Za-z0-9+/=\\s]+)-----END PRIVATE KEY-----");

    /**
     * The result of {@link #load}.
     *
     * @param keyStore the key store with the key and the chain (alias
     * {@link #ALIAS}, password {@link #PASSWORD})
     * @param certificate the server certificate (the first certificate of
     * the chain)
     */
    public record Loaded(KeyStore keyStore, X509Certificate certificate) {

    }

    private PemKeys() {
    }

    /**
     * Reads the two files and makes sure that the key is the key of the
     * certificate.
     *
     * @param certFile the certificate chain, server certificate first
     * @param keyFile the private key in PKCS#8 format (RSA or EC)
     * @return the key store and the server certificate
     * @throws IOException if a file is not readable
     * @throws GeneralSecurityException if the content is not correct
     */
    public static Loaded load(Path certFile, Path keyFile) throws IOException, GeneralSecurityException {
        byte[] certBytes = Files.readAllBytes(certFile);
        String keyText = Files.readString(keyFile, StandardCharsets.US_ASCII);

        Collection<? extends Certificate> certs = CertificateFactory.getInstance("X.509")
                .generateCertificates(new ByteArrayInputStream(certBytes));
        if (certs.isEmpty()) {
            throw new GeneralSecurityException("The file contains no certificate: " + certFile);
        }
        List<Certificate> chain = List.copyOf(certs);
        X509Certificate server = (X509Certificate) chain.get(0);

        PrivateKey key = privateKey(keyText, keyFile);
        if (!matches(key, server)) {
            throw new GeneralSecurityException("The private key is not the key of the certificate: key=" + keyFile
                    + " certificate=" + certFile);
        }

        KeyStore ks = KeyStore.getInstance("PKCS12");
        ks.load(null, null);
        ks.setKeyEntry(ALIAS, key, PASSWORD, chain.toArray(new Certificate[0]));
        return new Loaded(ks, server);
    }

    private static PrivateKey privateKey(String text, Path file) throws GeneralSecurityException {
        Matcher m = PKCS8.matcher(text);
        if (!m.find()) {
            throw new GeneralSecurityException("The key file has no key in PKCS#8 format (BEGIN PRIVATE KEY): " + file);
        }
        byte[] der = Base64.getMimeDecoder().decode(m.group(1));
        PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(der);
        for (String algorithm : List.of("RSA", "EC")) {
            try {
                return KeyFactory.getInstance(algorithm).generatePrivate(spec);
            } catch (InvalidKeySpecException e) {
                // try the next algorithm
            }
        }
        throw new GeneralSecurityException("The key is not an RSA key or an EC key: " + file);
    }

    /**
     * Signs random data with the key and verifies the signature with the
     * public key of the certificate. This operates for all key algorithms.
     */
    private static boolean matches(PrivateKey key, X509Certificate cert) throws GeneralSecurityException {
        String algorithm = switch (key.getAlgorithm()) {
            case "RSA" -> "SHA256withRSA";
            case "EC" -> "SHA256withECDSA";
            default -> throw new GeneralSecurityException("Key algorithm not supported: " + key.getAlgorithm());
        };
        if (!key.getAlgorithm().equals(cert.getPublicKey().getAlgorithm())) {
            return false;
        }
        byte[] data = new byte[32];
        new SecureRandom().nextBytes(data);
        Signature sign = Signature.getInstance(algorithm);
        sign.initSign(key);
        sign.update(data);
        byte[] signature = sign.sign();
        Signature verify = Signature.getInstance(algorithm);
        verify.initVerify(cert.getPublicKey());
        verify.update(data);
        return verify.verify(signature);
    }
}
