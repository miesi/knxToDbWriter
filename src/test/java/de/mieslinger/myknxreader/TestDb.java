/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader;

import static org.junit.jupiter.api.Assertions.fail;

import de.mieslinger.myknxreader.db.DbConfig;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * The MariaDB of the integration tests. The Maven properties
 * knx.test.jdbc.url, knx.test.jdbc.user and knx.test.jdbc.password (pom.xml)
 * give the connection data.
 * <p>
 * CAUTION: {@link #reset()} deletes all tables in the database. The database
 * name must contain "test".
 */
public final class TestDb {

    private TestDb() {
    }

    /**
     * @return the connection data
     */
    public static DbConfig config() {
        return DbConfig.of(DbConfig.MARIADB_DRIVER, url(), user(), password());
    }

    /** @return the JDBC URL */
    public static String url() {
        return System.getProperty("knx.test.jdbc.url", "jdbc:mariadb://127.0.0.1:3306/knx_test?sslMode=disable");
    }

    /** @return the user */
    public static String user() {
        return System.getProperty("knx.test.jdbc.user", "knx_test");
    }

    /** @return the password */
    public static String password() {
        return System.getProperty("knx.test.jdbc.password", "knx_test");
    }

    /**
     * Deletes all tables in the test database. Stops the test if the
     * database is not available or the name does not contain "test".
     */
    public static void reset() {
        DbConfig db = config();
        try (Connection c = db.connect(); Statement s = c.createStatement()) {
            String name;
            try (ResultSet rs = s.executeQuery("select database()")) {
                rs.next();
                name = rs.getString(1);
            }
            if (name == null || !name.contains("test")) {
                fail("The name of the test database must contain \"test\": " + name);
            }
            List<String> tables = new ArrayList<>();
            try (ResultSet rs = s.executeQuery("select table_name from information_schema.tables where table_schema = database()")) {
                while (rs.next()) {
                    tables.add(rs.getString(1));
                }
            }
            for (String t : tables) {
                s.executeUpdate("drop table `" + t + "`");
            }
        } catch (SQLException e) {
            fail("The MariaDB for the integration tests is not available (" + db.safeUrl() + "): " + e.getMessage()
                    + ". See README.md, section Tests.");
        }
    }

    /**
     * Runs SQL statements.
     *
     * @param sql the statements
     */
    public static void exec(String... sql) {
        try (Connection c = config().connect(); Statement s = c.createStatement()) {
            for (String q : sql) {
                s.executeUpdate(q);
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * @param sql a query with one result column
     * @param params the parameters
     * @return the values of the first column
     */
    public static List<String> column(String sql, Object... params) {
        try (Connection c = config().connect(); PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) {
                ps.setObject(i + 1, params[i]);
            }
            List<String> result = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(rs.getString(1));
                }
            }
            return result;
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
