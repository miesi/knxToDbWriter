/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.db;

import de.mieslinger.myknxreader.knx.TelegramType;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Reads telegrams from the table knx_log for the debug pages and for the
 * start of the value cache. Each method uses a new connection.
 */
public final class TelegramStore {

    /** The default number of rows on a debug page. */
    public static final int DEFAULT_LIMIT = 1000;
    /** The maximum number of rows on a debug page. */
    public static final int MAX_LIMIT = 20_000;

    private static final String COLUMNS = "ts, ev_type, src_addr, dst_addr, dst_desc, dpt, value, asdu";

    /**
     * The sort keys of the debug pages (URL parameter "sort") and their SQL
     * expressions. Addresses sort by their numbers (1/0/2 before 1/0/10).
     */
    private static final Map<String, List<String>> SORT = new LinkedHashMap<>();

    static {
        SORT.put("zeit", List.of("ts"));
        SORT.put("typ", List.of("ev_type"));
        SORT.put("geraet", List.of(
                "cast(substring_index(src_addr, '.', 1) as unsigned)",
                "cast(substring_index(substring_index(src_addr, '.', 2), '.', -1) as unsigned)",
                "cast(substring_index(src_addr, '.', -1) as unsigned)"));
        SORT.put("ga", List.of(
                "cast(substring_index(dst_addr, '/', 1) as unsigned)",
                "cast(substring_index(substring_index(dst_addr, '/', 2), '/', -1) as unsigned)",
                "cast(substring_index(dst_addr, '/', -1) as unsigned)"));
        SORT.put("name", List.of("dst_desc"));
        // Numbers sort by their value, texts by their characters.
        SORT.put("wert", List.of("cast(value as double)", "value"));
    }

    /**
     * One row of knx_log.
     *
     * @param ts the time
     * @param type the telegram type (NULL in version 1.x gives WRITE)
     * @param src the individual address of the sender
     * @param dst the group address
     * @param desc the name of the group address (column dst_desc)
     * @param dpt the datapoint type, empty if unknown
     * @param value the formatted value, empty for a read request
     * @param asdu the data as hexadecimal digits, null in version 1.x
     */
    public record Row(Instant ts, TelegramType type, String src, String dst, String desc, String dpt,
            String value, String asdu) {

    }

    /**
     * A device (sender) with the number of its telegrams.
     *
     * @param address the individual address
     * @param count the number of telegrams in the time range
     * @param last the time of the last telegram
     */
    public record Device(String address, long count, Instant last) {

    }

    /**
     * The filter and the sequence of a debug page.
     *
     * @param dst the group address or null
     * @param src the individual address or null
     * @param from the start of the time range (inclusive) or null
     * @param to the end of the time range (exclusive) or null
     * @param sort a key of the sort map, for example "zeit"
     * @param ascending true for ascending sequence
     * @param limit the maximum number of rows
     */
    public record Query(String dst, String src, Instant from, Instant to, String sort, boolean ascending, int limit) {

        /**
         * @return the query with a known sort key and a limit in the
         * permitted range
         */
        public Query normalized() {
            String s = SORT.containsKey(sort) ? sort : "zeit";
            int l = limit <= 0 ? DEFAULT_LIMIT : Math.min(limit, MAX_LIMIT);
            return new Query(dst, src, from, to, s, ascending, l);
        }
    }

    private final DbConfig db;

    /**
     * @param db the connection data
     */
    public TelegramStore(DbConfig db) {
        this.db = db;
    }

    /**
     * @return the permitted sort keys
     */
    public static List<String> sortKeys() {
        return List.copyOf(SORT.keySet());
    }

    /**
     * Finds the telegrams for a debug page.
     *
     * @param query the filter and the sequence
     * @return the rows, a maximum of query.limit() rows
     * @throws SQLException if the query fails
     */
    public List<Row> find(Query query) throws SQLException {
        Query q = query.normalized();
        StringBuilder sql = new StringBuilder("select " + COLUMNS + " from knx_log where 1=1");
        List<Object> params = new ArrayList<>();
        filter(sql, params, q.dst(), q.src(), q.from(), q.to());
        String dir = q.ascending() ? " asc" : " desc";
        sql.append(" order by ");
        for (String expr : SORT.get(q.sort())) {
            sql.append(expr).append(dir).append(", ");
        }
        // The time is always the last sort key, so that the sequence is stable.
        sql.append("ts").append(dir);
        sql.append(" limit ").append(q.limit());
        try (Connection c = db.connect(); PreparedStatement ps = c.prepareStatement(sql.toString())) {
            bind(ps, params);
            return rows(ps);
        }
    }

    /**
     * Finds the last telegram with a value before a time. The debug page of
     * a group address shows the state at the start of the time range ("Was
     * the light on at 02:00?").
     *
     * @param dst the group address
     * @param src the individual address or null
     * @param before the time
     * @return the row or empty
     * @throws SQLException if the query fails
     */
    public Optional<Row> lastBefore(String dst, String src, Instant before) throws SQLException {
        StringBuilder sql = new StringBuilder("select " + COLUMNS + " from knx_log where 1=1");
        List<Object> params = new ArrayList<>();
        filter(sql, params, dst, src, null, before);
        sql.append(" and (ev_type is null or ev_type <> 'read') order by ts desc limit 1");
        try (Connection c = db.connect(); PreparedStatement ps = c.prepareStatement(sql.toString())) {
            bind(ps, params);
            List<Row> r = rows(ps);
            return r.isEmpty() ? Optional.empty() : Optional.of(r.get(0));
        }
    }

    /**
     * Finds the last telegram with a value for each group address. The value
     * cache uses this method at the start. The index dst_ts makes each query
     * fast.
     *
     * @param addresses the group addresses, for example "1/0/9"
     * @return the rows (no row for an address without telegrams)
     * @throws SQLException if a query fails
     */
    public List<Row> lastValues(List<String> addresses) throws SQLException {
        List<Row> result = new ArrayList<>();
        String sql = "select " + COLUMNS + " from knx_log where dst_addr = ?"
                + " and (ev_type is null or ev_type <> 'read') order by ts desc limit 1";
        try (Connection c = db.connect(); PreparedStatement ps = c.prepareStatement(sql)) {
            for (String a : addresses) {
                ps.setString(1, a);
                result.addAll(rows(ps));
            }
        }
        return result;
    }

    /**
     * Finds the devices that sent telegrams in a time range.
     *
     * @param since the start of the time range
     * @return the devices, sorted by address
     * @throws SQLException if the query fails
     */
    public List<Device> devices(Instant since) throws SQLException {
        String sql = "select src_addr, count(*), max(ts) from knx_log where ts >= ? group by src_addr"
                + " order by " + String.join(", ", SORT.get("geraet"));
        List<Device> result = new ArrayList<>();
        try (Connection c = db.connect(); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setTimestamp(1, Timestamp.from(since));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(new Device(rs.getString(1), rs.getLong(2), rs.getTimestamp(3).toInstant()));
                }
            }
        }
        return result;
    }

    /**
     * @return true if a query on knx_log is possible
     */
    public boolean ping() {
        try (Connection c = db.connect(); PreparedStatement ps = c.prepareStatement("select 1 from knx_log limit 1")) {
            ps.executeQuery().close();
            return true;
        } catch (SQLException e) {
            return false;
        }
    }

    private static void filter(StringBuilder sql, List<Object> params, String dst, String src, Instant from, Instant to) {
        if (dst != null && !dst.isBlank()) {
            sql.append(" and dst_addr = ?");
            params.add(dst.trim());
        }
        if (src != null && !src.isBlank()) {
            sql.append(" and src_addr = ?");
            params.add(src.trim());
        }
        if (from != null) {
            sql.append(" and ts >= ?");
            params.add(Timestamp.from(from));
        }
        if (to != null) {
            sql.append(" and ts < ?");
            params.add(Timestamp.from(to));
        }
    }

    private static void bind(PreparedStatement ps, List<Object> params) throws SQLException {
        for (int i = 0; i < params.size(); i++) {
            Object p = params.get(i);
            if (p instanceof Timestamp t) {
                ps.setTimestamp(i + 1, t);
            } else {
                ps.setString(i + 1, (String) p);
            }
        }
    }

    private static List<Row> rows(PreparedStatement ps) throws SQLException {
        List<Row> result = new ArrayList<>();
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                result.add(new Row(
                        rs.getTimestamp("ts").toInstant(),
                        TelegramType.fromDb(rs.getString("ev_type")),
                        rs.getString("src_addr"),
                        rs.getString("dst_addr"),
                        rs.getString("dst_desc"),
                        rs.getString("dpt"),
                        rs.getString("value"),
                        rs.getString("asdu")));
            }
        }
        return result;
    }
}
