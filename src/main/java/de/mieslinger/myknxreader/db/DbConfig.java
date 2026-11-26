/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.db;

import de.mieslinger.myknxreader.log.Kv;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The connection data of the database.
 *
 * @param driverClass the JDBC driver class
 * @param url the JDBC URL
 * @param user the database user
 * @param password the password of the database user
 */
public record DbConfig(String driverClass, String url, String user, String password) {

    private static final Logger logger = LoggerFactory.getLogger(DbConfig.class);
    /** The JDBC driver of version 2.x. */
    public static final String MARIADB_DRIVER = "org.mariadb.jdbc.Driver";

    /**
     * Makes the connection data and changes the values of version 1.x
     * (MySQL Connector/J) to MariaDB Connector/J. Writes a warning for each
     * change.
     *
     * @param driverClass the JDBC driver class from the command line
     * @param url the JDBC URL from the command line
     * @param user the database user
     * @param password the password
     * @return the connection data
     */
    public static DbConfig of(String driverClass, String url, String user, String password) {
        String d = driverClass;
        if ("com.mysql.jdbc.Driver".equals(d) || "com.mysql.cj.jdbc.Driver".equals(d)) {
            logger.warn(Kv.msg("The MySQL JDBC driver is not in version 2.x. The service uses the MariaDB driver. Change the option -c.",
                    "old", d, "new", MARIADB_DRIVER));
            d = MARIADB_DRIVER;
        }
        String u = url;
        if (u.startsWith("jdbc:mysql:")) {
            u = "jdbc:mariadb:" + u.substring("jdbc:mysql:".length());
            logger.warn(Kv.msg("The JDBC URL starts with jdbc:mysql:. The service uses jdbc:mariadb:. Change the option -j.",
                    "url", safeUrl(u)));
        }
        return new DbConfig(d, u, user, password);
    }

    /**
     * Gets the driver class into the JVM.
     *
     * @throws ClassNotFoundException if the class is not in the jar
     */
    public void loadDriver() throws ClassNotFoundException {
        // The shaded jar merges META-INF/services. Class.forName() is also
        // necessary for a driver that is not a registered service.
        Class.forName(driverClass);
    }

    /**
     * Opens a new connection.
     *
     * @return the connection
     * @throws SQLException if the connection fails
     */
    public Connection connect() throws SQLException {
        return DriverManager.getConnection(url, user, password);
    }

    /**
     * @return the URL without query parameters, for log messages and the
     * status page
     */
    public String safeUrl() {
        return safeUrl(url);
    }

    private static String safeUrl(String url) {
        int q = url.indexOf('?');
        return q < 0 ? url : url.substring(0, q) + "?...";
    }

    /**
     * Gives an instruction for a frequent connection problem.
     *
     * @param e the error of the connection
     * @return a hint (STE English) or null
     */
    public static String hint(SQLException e) {
        String m = String.valueOf(e.getMessage()).toLowerCase();
        if (m.contains("ssl") || m.contains("tls") || m.contains("certificate")) {
            return "MariaDB Connector/J 4.x uses TLS by default (sslMode=verify-full). "
                    + "For a server without TLS, add ?sslMode=disable to the JDBC URL.";
        }
        if (m.contains("no suitable driver")) {
            return "The JDBC URL must start with jdbc:mariadb://.";
        }
        return null;
    }

    @Override
    public String toString() {
        return "DbConfig[driver=" + driverClass + ", url=" + safeUrl() + ", user=" + user + "]";
    }
}
