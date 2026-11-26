/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader;

import de.mieslinger.myknxreader.ga.GaCatalog;
import de.mieslinger.myknxreader.ga.GroupAddressFile;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

/**
 * The synthetic group address file src/test/resources/ga-sample.csv. It has
 * the format of the ETS export (ISO-8859-1, CRLF) and contains no data of a
 * house.
 * <p>
 * Content: 32 group addresses, 30 with a datapoint type, 4 switch/status
 * pairs (EG Diele, EG Küche, EG Wohnen dimmer, OG Diele), 24 addresses that
 * are not part of a pair.
 */
public final class TestData {

    /** The resource name. */
    public static final String SAMPLE = "/ga-sample.csv";

    private TestData() {
    }

    /**
     * @return the catalog of the sample file
     */
    public static GaCatalog catalog() {
        try (InputStream in = TestData.class.getResourceAsStream(SAMPLE)) {
            return GroupAddressFile.parse(new InputStreamReader(in, StandardCharsets.ISO_8859_1));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * @return the path of the sample file
     */
    public static Path path() {
        try {
            return Path.of(TestData.class.getResource(SAMPLE).toURI());
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }
}
