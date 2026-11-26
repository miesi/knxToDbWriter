/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.db;

import de.mieslinger.myknxreader.log.Kv;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tuwien.auto.calimero.GroupAddress;

/**
 * Makes and updates the tables.
 * <p>
 * Tables:
 * <ul>
 * <li>knx_log: one row for each telegram. The service removes rows that are
 * older than the retention time.</li>
 * <li>data_&lt;ga&gt;_&lt;dpt&gt;: one table for each group address with a
 * numeric datapoint type (5, 6, 7, 8, 9, 12, 13, 14), for example
 * data_5_0_2_9_001. These tables have no retention time.</li>
 * </ul>
 * All DDL statements use a new connection. Version 1.x did this to prevent a
 * problem with MariaDB 10.8.3 on OmniOS (commit 80f9690).
 */
public final class Schema {

    private static final Logger logger = LoggerFactory.getLogger(Schema.class);
    private static final Pattern SAFE_NAME = Pattern.compile("[a-z0-9_]+");

    /** The name of the telegram table. */
    public static final String LOG_TABLE = "knx_log";

    static final String CREATE_LOG = """
            create table knx_log (
              ts timestamp(6) NOT NULL DEFAULT current_timestamp(6),
              src_addr varchar(16) not null,
              dst_addr varchar(16) not null,
              dst_desc varchar(400),
              dpt varchar(10) not null,
              value varchar(40) not null,
              ev_type varchar(16),
              asdu varchar(64),
              key (ts),
              key dst_ts (dst_addr, ts),
              key src_ts (src_addr, ts)
            )""";

    /**
     * The SQL type of the column "value" in a data table.
     */
    public enum DataKind {
        /** No data table for this datapoint type. */
        NONE(null),
        /** 1-byte and 2-byte values, 4-byte signed values. */
        INTEGER("integer"),
        /** 4-byte unsigned values (DPT 12). Version 1.x used "integer". */
        BIGINT("bigint"),
        /** float values (DPT 9 and 14). */
        DOUBLE("double");

        private final String sqlType;

        DataKind(String sqlType) {
            this.sqlType = sqlType;
        }

        /**
         * @return the SQL type
         */
        public String sqlType() {
            return sqlType;
        }
    }

    private Schema() {
    }

    /**
     * @param main the main number of the datapoint type
     * @return the type of the data table, the same types as version 1.x
     */
    public static DataKind dataKind(int main) {
        return switch (main) {
            case 5, 6, 7, 8, 13 -> DataKind.INTEGER;
            case 12 -> DataKind.BIGINT;
            case 9, 14 -> DataKind.DOUBLE;
            default -> DataKind.NONE;
        };
    }

    /**
     * @param ga the group address, for example 5/0/2
     * @param dptId the datapoint type, for example 9.001
     * @return the table name, for example data_5_0_2_9_001
     */
    public static String dataTableName(GroupAddress ga, String dptId) {
        String name = "data_" + ga.toString().replace('/', '_') + "_" + dptId.replace('.', '_');
        if (!SAFE_NAME.matcher(name).matches()) {
            // Not possible with a GroupAddress and a DPT from DptIds. This
            // check makes sure that no other text goes into SQL.
            throw new IllegalArgumentException("unsafe table name: " + name);
        }
        return name;
    }

    /**
     * Makes the table knx_log, or updates a table of version 1.x.
     * <p>
     * The update adds the columns ev_type and asdu (instant operation, no
     * copy of the table) and the indexes dst_ts and src_ts (online
     * operation). The index operation reads the full table one time. On a
     * large table, this can continue for some minutes.
     *
     * @param db the connection data
     * @throws SQLException if a statement fails
     */
    public static void ensure(DbConfig db) throws SQLException {
        try (Connection c = db.connect()) {
            if (!tableExists(c, LOG_TABLE)) {
                try (Statement s = c.createStatement()) {
                    s.executeUpdate(CREATE_LOG);
                }
                logger.info(Kv.msg("The service created the table.", "table", LOG_TABLE));
                return;
            }
            boolean evType = columnExists(c, LOG_TABLE, "ev_type");
            boolean asdu = columnExists(c, LOG_TABLE, "asdu");
            if (!evType || !asdu) {
                StringBuilder sql = new StringBuilder("alter table knx_log ");
                if (!evType) {
                    sql.append("add column ev_type varchar(16)");
                }
                if (!asdu) {
                    sql.append(evType ? "" : ", ").append("add column asdu varchar(64)");
                }
                try (Statement s = c.createStatement()) {
                    s.executeUpdate(sql.toString());
                }
                logger.info(Kv.msg("The service added columns to the table.", "table", LOG_TABLE,
                        "ev_type", !evType, "asdu", !asdu));
            }
            addIndexIfMissing(c, "dst_ts", "dst_addr, ts");
            addIndexIfMissing(c, "src_ts", "src_addr, ts");
        }
    }

    private static void addIndexIfMissing(Connection c, String name, String columns) throws SQLException {
        if (indexExists(c, LOG_TABLE, name)) {
            return;
        }
        logger.info(Kv.msg("The service adds an index to the table. On a large table, this can take some minutes.",
                "table", LOG_TABLE, "index", name, "columns", columns));
        long start = System.currentTimeMillis();
        try (Statement s = c.createStatement()) {
            s.executeUpdate("alter table knx_log add index " + name + " (" + columns + "), algorithm=inplace, lock=none");
        }
        logger.info(Kv.msg("The service added the index.", "table", LOG_TABLE, "index", name,
                "duration_ms", System.currentTimeMillis() - start));
    }

    /**
     * Makes a data table if it does not exist.
     *
     * @param db the connection data
     * @param table the table name from {@link #dataTableName}
     * @param kind the type of the column "value"
     * @throws SQLException if the statement fails
     */
    public static void ensureDataTable(DbConfig db, String table, DataKind kind) throws SQLException {
        if (!SAFE_NAME.matcher(table).matches() || kind == DataKind.NONE) {
            throw new IllegalArgumentException("unsafe table name or no data kind: " + table);
        }
        try (Connection c = db.connect(); Statement s = c.createStatement()) {
            s.executeUpdate("create table if not exists " + table + " ("
                    + "ts timestamp(6) NOT NULL DEFAULT current_timestamp(6),"
                    + "value " + kind.sqlType() + " not null,"
                    + "primary key (ts))");
        }
    }

    static boolean tableExists(Connection c, String table) throws SQLException {
        return exists(c, "select 1 from information_schema.tables where table_schema = database() and table_name = ?",
                table, null);
    }

    static boolean columnExists(Connection c, String table, String column) throws SQLException {
        return exists(c, "select 1 from information_schema.columns where table_schema = database() and table_name = ? and column_name = ?",
                table, column);
    }

    static boolean indexExists(Connection c, String table, String index) throws SQLException {
        return exists(c, "select 1 from information_schema.statistics where table_schema = database() and table_name = ? and index_name = ?",
                table, index);
    }

    private static boolean exists(Connection c, String sql, String a, String b) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, a);
            if (b != null) {
                ps.setString(2, b);
            }
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }
}
