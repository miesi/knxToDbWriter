/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.web;

import de.mieslinger.myknxreader.db.DbWriter;
import de.mieslinger.myknxreader.db.TelegramStore;
import de.mieslinger.myknxreader.ga.GaCatalog;
import de.mieslinger.myknxreader.ga.Pairing;
import de.mieslinger.myknxreader.knx.KnxBus;
import de.mieslinger.myknxreader.knx.TelegramHub;
import de.mieslinger.myknxreader.knx.ValueCache;
import java.time.Instant;
import java.time.ZoneId;

/**
 * The parts of the service that the web pages and the REST API use.
 *
 * @param catalog the group addresses from the ETS export
 * @param pairing the switch/status pairs
 * @param cache the last values
 * @param hub the telegram distribution
 * @param live the live connections of the web pages
 * @param bus the KNX connection
 * @param store the read access to the database
 * @param dbWriter the database writer
 * @param gaFile the path of the ETS export, for the status page
 * @param dbUrl the JDBC URL without parameters, for the status page
 * @param retentionMonths the retention time of knx_log
 * @param started the start time of the service
 * @param version the version of the service
 * @param zone the time zone for the web pages
 */
public record WebContext(GaCatalog catalog, Pairing.Result pairing, ValueCache cache, TelegramHub hub,
        LiveEvents live, KnxBus bus, TelegramStore store, DbWriter dbWriter, String gaFile, String dbUrl,
        int retentionMonths, Instant started, String version, ZoneId zone) {

}
