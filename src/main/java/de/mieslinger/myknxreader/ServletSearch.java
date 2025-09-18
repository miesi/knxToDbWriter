/*
 * The MIT License
 *
 * Copyright 2024 mieslingert.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */
package de.mieslinger.myknxreader;

import java.io.IOException;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.text.SimpleDateFormat;
import java.util.Date;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Servlet for searching KNX event history
 * @author mieslingert
 */
public class ServletSearch extends HttpServlet {
    
    private static final Logger logger = LoggerFactory.getLogger(ServletSearch.class);
    private static String jdbcUrl;
    private static String jdbcClass;
    private static String dbUser;
    private static String dbPassword;
    
    public static void setDbConfig(String jdbcClass, String jdbcUrl, String dbUser, String dbPassword) {
        ServletSearch.jdbcClass = jdbcClass;
        ServletSearch.jdbcUrl = jdbcUrl;
        ServletSearch.dbUser = dbUser;
        ServletSearch.dbPassword = dbPassword;
    }

    @Override
    protected void doGet(HttpServletRequest request, HttpServletResponse response)
            throws ServletException, IOException {
        
        String srcAddr = request.getParameter("src_addr");
        String dstAddr = request.getParameter("dst_addr");
        
        if (srcAddr == null && dstAddr == null) {
            showSearchForm(request, response);
        } else {
            showSearchResults(request, response, srcAddr, dstAddr);
        }
    }
    
    @Override
    protected void doPost(HttpServletRequest request, HttpServletResponse response)
            throws ServletException, IOException {
        doGet(request, response);
    }
    
    private void showSearchForm(HttpServletRequest request, HttpServletResponse response)
            throws ServletException, IOException {
        
        response.setContentType("text/html;charset=UTF-8");
        PrintWriter out = response.getWriter();
        
        try {
            out.println("<!DOCTYPE html>");
            out.println("<html>");
            out.println("<head>");
            out.println("<title>KNX Event Search</title>");
            out.println("<style>");
            out.println("body { font-family: Arial, sans-serif; margin: 40px; }");
            out.println("h1 { color: #333; }");
            out.println(".search-form { background: #f5f5f5; padding: 20px; border-radius: 5px; max-width: 500px; }");
            out.println("label { display: block; margin-top: 10px; font-weight: bold; }");
            out.println("input[type=text] { width: 200px; padding: 5px; margin-top: 5px; }");
            out.println("input[type=submit] { background: #007cba; color: white; padding: 10px 20px; border: none; border-radius: 3px; margin-top: 15px; cursor: pointer; }");
            out.println("input[type=submit]:hover { background: #005a87; }");
            out.println(".info { color: #666; font-size: 0.9em; margin-top: 5px; }");
            out.println("</style>");
            out.println("</head>");
            out.println("<body>");
            
            out.println("<h1>KNX Event History Search</h1>");
            
            out.println("<div class='search-form'>");
            out.println("<form method='get' action='/search'>");
            
            out.println("<label for='src_addr'>Source Address:</label>");
            out.println("<input type='text' id='src_addr' name='src_addr' placeholder='e.g. 1.2.63'>");
            out.println("<div class='info'>Leave empty to search all source addresses</div>");
            
            out.println("<label for='dst_addr'>Destination Address:</label>");
            out.println("<input type='text' id='dst_addr' name='dst_addr' placeholder='e.g. 5/0/2'>");
            out.println("<div class='info'>Leave empty to search all destination addresses</div>");
            
            out.println("<input type='submit' value='Search Events'>");
            out.println("</form>");
            out.println("</div>");
            
            out.println("<p><a href='/'>← Back to Main Page</a></p>");
            
            out.println("</body>");
            out.println("</html>");
            
        } finally {
            out.close();
        }
    }
    
    private void showSearchResults(HttpServletRequest request, HttpServletResponse response, 
                                 String srcAddr, String dstAddr)
            throws ServletException, IOException {
        
        response.setContentType("text/html;charset=UTF-8");
        PrintWriter out = response.getWriter();
        Connection conn = null;
        
        try {
            out.println("<!DOCTYPE html>");
            out.println("<html>");
            out.println("<head>");
            out.println("<title>KNX Event Search Results</title>");
            out.println("<style>");
            out.println("body { font-family: Arial, sans-serif; margin: 20px; }");
            out.println("h1 { color: #333; }");
            out.println("table { border-collapse: collapse; width: 100%; margin-top: 20px; }");
            out.println("th, td { border: 1px solid #ddd; padding: 8px; text-align: left; }");
            out.println("th { background-color: #f2f2f2; font-weight: bold; }");
            out.println("tr:nth-child(even) { background-color: #f9f9f9; }");
            out.println(".search-again { background: #f5f5f5; padding: 15px; border-radius: 5px; margin: 20px 0; }");
            out.println("input[type=text] { padding: 5px; margin: 0 5px; }");
            out.println("input[type=submit] { background: #007cba; color: white; padding: 8px 15px; border: none; border-radius: 3px; cursor: pointer; margin: 0 5px; }");
            out.println("input[type=submit]:hover { background: #005a87; }");
            out.println(".refresh-btn { background: #28a745; }");
            out.println(".refresh-btn:hover { background: #1e7e34; }");
            out.println(".no-results { color: #666; font-style: italic; padding: 20px; }");
            out.println("</style>");
            out.println("</head>");
            out.println("<body>");
            
            // Get database connection
            Class.forName(jdbcClass);
            conn = DriverManager.getConnection(jdbcUrl, dbUser, dbPassword);
            
            ResultSet rs = null;
            String dstDesc = "All Events";
            
            // Check if we should use per-GA table for dst_addr only searches
            if (dstAddr != null && !dstAddr.trim().isEmpty() && 
                (srcAddr == null || srcAddr.trim().isEmpty())) {
                
                // Try to find per-GA table and get description
                rs = searchPerGATable(conn, dstAddr.trim(), out);
                if (rs != null) {
                    // Get description from knx_log for title
                    PreparedStatement descStmt = conn.prepareStatement(
                        "SELECT dst_desc FROM knx_log WHERE dst_addr = ? LIMIT 1");
                    descStmt.setString(1, dstAddr.trim());
                    ResultSet descRs = descStmt.executeQuery();
                    if (descRs.next()) {
                        dstDesc = descRs.getString("dst_desc");
                    }
                    descRs.close();
                    descStmt.close();
                }
            }
            
            // If no per-GA table found or mixed search, use knx_log table
            if (rs == null) {
                rs = searchKnxLogTable(conn, srcAddr, dstAddr);
                
                // Get destination description for title
                if (dstAddr != null && !dstAddr.trim().isEmpty()) {
                    PreparedStatement descStmt = conn.prepareStatement(
                        "SELECT dst_desc FROM knx_log WHERE dst_addr = ? LIMIT 1");
                    descStmt.setString(1, dstAddr.trim());
                    ResultSet descRs = descStmt.executeQuery();
                    if (descRs.next()) {
                        dstDesc = descRs.getString("dst_desc");
                    }
                    descRs.close();
                    descStmt.close();
                }
            }
            
            out.println("<h1>" + escapeHtml(dstDesc) + "</h1>");
            
            // Search criteria display
            out.println("<p><strong>Search Criteria:</strong> ");
            if (srcAddr != null && !srcAddr.trim().isEmpty()) {
                out.println("Source: " + escapeHtml(srcAddr) + " ");
            }
            if (dstAddr != null && !dstAddr.trim().isEmpty()) {
                out.println("Destination: " + escapeHtml(dstAddr) + " ");
            }
            if ((srcAddr == null || srcAddr.trim().isEmpty()) && 
                (dstAddr == null || dstAddr.trim().isEmpty())) {
                out.println("All events");
            }
            out.println("</p>");
            
            // Refresh button
            out.println("<form method='get' action='/search' style='display: inline;'>");
            if (srcAddr != null && !srcAddr.trim().isEmpty()) {
                out.println("<input type='hidden' name='src_addr' value='" + escapeHtml(srcAddr) + "'>");
            }
            if (dstAddr != null && !dstAddr.trim().isEmpty()) {
                out.println("<input type='hidden' name='dst_addr' value='" + escapeHtml(dstAddr) + "'>");
            }
            out.println("<input type='submit' value='Refresh' class='refresh-btn'>");
            out.println("</form>");
            
            // Results table
            out.println("<table>");
            out.println("<tr>");
            out.println("<th>Timestamp</th>");
            out.println("<th>Source Address</th>");
            out.println("<th>Destination Address</th>");
            out.println("<th>Value</th>");
            out.println("</tr>");
            
            SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
            boolean hasResults = false;
            
            if (rs != null) {
                while (rs.next()) {
                    hasResults = true;
                    Timestamp ts = rs.getTimestamp("ts");
                    String src = null;
                    String dst = null;
                    String value = null;
                    
                    // Handle different result set structures
                    try {
                        src = rs.getString("src_addr");
                        dst = rs.getString("dst_addr");
                        value = rs.getString("value");
                    } catch (SQLException e) {
                        // Per-GA table only has ts and value
                        src = "N/A";
                        dst = dstAddr;
                        try {
                            value = rs.getString("value");
                        } catch (SQLException ex) {
                            value = String.valueOf(rs.getDouble("value"));
                        }
                    }
                    
                    out.println("<tr>");
                    out.println("<td>" + dateFormat.format(new Date(ts.getTime())) + "</td>");
                    out.println("<td>" + escapeHtml(src) + "</td>");
                    out.println("<td>" + escapeHtml(dst) + "</td>");
                    out.println("<td>" + escapeHtml(value) + "</td>");
                    out.println("</tr>");
                }
            }
            
            if (!hasResults) {
                out.println("<tr><td colspan='4' class='no-results'>No events found matching your criteria.</td></tr>");
            }
            
            out.println("</table>");
            
            // New search form
            out.println("<div class='search-again'>");
            out.println("<h3>Search Again</h3>");
            out.println("<form method='get' action='/search'>");
            out.println("Source Address: <input type='text' name='src_addr' placeholder='e.g. 1.2.63' value='" + 
                       (srcAddr != null ? escapeHtml(srcAddr) : "") + "'>");
            out.println("Destination Address: <input type='text' name='dst_addr' placeholder='e.g. 5/0/2' value='" + 
                       (dstAddr != null ? escapeHtml(dstAddr) : "") + "'>");
            out.println("<input type='submit' value='Search'>");
            out.println("</form>");
            out.println("</div>");
            
            out.println("<p><a href='/'>← Back to Main Page</a></p>");
            
            out.println("</body>");
            out.println("</html>");
            
            if (rs != null) {
                rs.close();
            }
            
        } catch (Exception e) {
            logger.error("Error executing search query", e);
            out.println("<h1>Error</h1>");
            out.println("<p>An error occurred while searching: " + escapeHtml(e.getMessage()) + "</p>");
            out.println("<p><a href='/search'>← Back to Search</a></p>");
        } finally {
            if (conn != null) {
                try {
                    conn.close();
                } catch (SQLException e) {
                    logger.warn("Error closing database connection", e);
                }
            }
            out.close();
        }
    }
    
    /**
     * Search per-GroupAddress tables for destination address only searches
     */
    private ResultSet searchPerGATable(Connection conn, String dstAddr, PrintWriter out) {
        try {
            // First get the DPT for this group address from knx_log
            PreparedStatement dptStmt = conn.prepareStatement(
                "SELECT dpt FROM knx_log WHERE dst_addr = ? LIMIT 1");
            dptStmt.setString(1, dstAddr);
            ResultSet dptRs = dptStmt.executeQuery();
            
            if (!dptRs.next()) {
                dptRs.close();
                dptStmt.close();
                return null; // No DPT found
            }
            
            String dpt = dptRs.getString("dpt");
            dptRs.close();
            dptStmt.close();
            
            // Check if this DPT is stored in per-GA tables
            String[] parts = dpt.split("\\.");
            if (parts.length < 1) return null;
            
            int mainNumber = Integer.parseInt(parts[0]);
            if (mainNumber != 5 && mainNumber != 6 && mainNumber != 7 && mainNumber != 8 && 
                mainNumber != 9 && mainNumber != 12 && mainNumber != 13 && mainNumber != 14) {
                return null; // Not stored in per-GA tables
            }
            
            // Generate table name: data_5_0_2_9_001
            String tableName = "data_" + dstAddr.replace('/', '_') + "_" + dpt.replace('.', '_');
            
            // Check if table exists and query it
            PreparedStatement checkStmt = conn.prepareStatement(
                "SELECT 1 FROM " + tableName + " LIMIT 1");
            try {
                checkStmt.execute();
                checkStmt.close();
                
                // Table exists, query it
                PreparedStatement queryStmt = conn.prepareStatement(
                    "SELECT ts, value FROM " + tableName + " ORDER BY ts DESC LIMIT 100");
                return queryStmt.executeQuery();
                
            } catch (SQLException e) {
                // Table doesn't exist
                checkStmt.close();
                return null;
            }
            
        } catch (Exception e) {
            logger.warn("Error searching per-GA table for " + dstAddr, e);
            return null;
        }
    }
    
    /**
     * Search knx_log table for mixed searches or fallback
     */
    private ResultSet searchKnxLogTable(Connection conn, String srcAddr, String dstAddr) throws SQLException {
        StringBuilder query = new StringBuilder();
        query.append("SELECT ts, src_addr, dst_addr, dst_desc, value FROM knx_log WHERE 1=1");
        
        if (srcAddr != null && !srcAddr.trim().isEmpty()) {
            query.append(" AND src_addr = ?");
        }
        if (dstAddr != null && !dstAddr.trim().isEmpty()) {
            query.append(" AND dst_addr = ?");
        }
        
        query.append(" ORDER BY ts DESC LIMIT 100");
        
        PreparedStatement stmt = conn.prepareStatement(query.toString());
        
        int paramIndex = 1;
        if (srcAddr != null && !srcAddr.trim().isEmpty()) {
            stmt.setString(paramIndex++, srcAddr.trim());
        }
        if (dstAddr != null && !dstAddr.trim().isEmpty()) {
            stmt.setString(paramIndex++, dstAddr.trim());
        }
        
        return stmt.executeQuery();
    }
    
    private String escapeHtml(String text) {
        if (text == null) return "";
        return text.replace("&", "&amp;")
                   .replace("<", "&lt;")
                   .replace(">", "&gt;")
                   .replace("\"", "&quot;")
                   .replace("'", "&#x27;");
    }
}