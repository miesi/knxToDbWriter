/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader;

import com.sampullara.cli.Argument;
import de.mieslinger.myknxreader.log.Kv;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The command line options of the service. The short names are the same as
 * in version 1.x. Use "-h" to show the list.
 */
public final class Config {

    private static final Logger logger = LoggerFactory.getLogger(Config.class);

    @Argument(alias = "g", description = "KNX IP interface for the KNXnet/IP tunnel")
    public String gateway = "192.168.178.1";

    @Argument(alias = "m", description = "Use KNXnet/IP routing (multicast 224.0.23.12) and not the tunnel")
    public Boolean multicast = false;

    @Argument(alias = "i", description = "Network interface for multicast, for example eth0")
    public String multicastInterface = "ifc0";

    @Argument(alias = "a", description = "Individual address of this service for multicast. Use an address that no device uses.")
    public String multicastAddress = "1.1.1";

    @Argument(alias = "j", description = "JDBC URL. MariaDB Connector/J 4 uses TLS by default. For a server without TLS, add ?sslMode=disable.")
    public String jdbcUrl = "jdbc:mariadb://localhost:3306/knx_test_db?sslMode=disable";

    @Argument(alias = "c", description = "JDBC driver class")
    public String jdbcClass = "org.mariadb.jdbc.Driver";

    @Argument(alias = "u", description = "Database user")
    public String dbUser = "testUser";

    @Argument(alias = "p", description = "Database password. Other users can see it with ps. Use -pf.")
    public String dbPassword = "";

    @Argument(alias = "pf", description = "File with the database password in the first line. Set the mode to 0600.")
    public String dbPasswordFile;

    @Argument(alias = "f", description = "ETS group address export (CSV, separator ;)")
    public String gaFile = "/etc/knx-logger/ga.csv";

    @Argument(alias = "cs", description = "Character set of the group address file")
    public String gaCharset = "ISO-8859-1";

    @Argument(alias = "d", description = "Write debug messages (one line for each telegram)")
    public Boolean debug = false;

    @Argument(alias = "hp", description = "Port of the web server. With -tc and -tk, the port uses HTTPS.")
    public Integer httpPort = 8980;

    @Argument(alias = "hb", description = "Bind addresses of the web server, separated by commas, for example 127.0.0.1,::1. 0.0.0.0 is all IPv4 addresses.")
    public String httpBind = "0.0.0.0";

    @Argument(alias = "tc", description = "TLS certificate chain (PEM, for example fullchain.pem). Use it with -tk. Then the service gives HTTPS and no HTTP.")
    public String tlsCert;

    @Argument(alias = "tk", description = "TLS private key (PEM, PKCS#8, for example privkey.pem). Use it with -tc.")
    public String tlsKey;

    @Argument(alias = "dw", description = "Maximum time in seconds to wait for the database at the start. 0 = no wait.")
    public Integer dbWaitSeconds = 60;

    @Argument(alias = "rm", description = "Retention time of the table knx_log in months")
    public Integer retentionMonths = 6;

    @Argument(alias = "h", description = "Show this help")
    public Boolean help = false;

    /**
     * @return the bind addresses of the web server (option -hb, separated by
     * commas)
     * @throws IllegalArgumentException if the list contains an empty address
     */
    public List<String> bindAddresses() {
        List<String> result = new ArrayList<>();
        for (String a : httpBind.split(",", -1)) {
            if (a.isBlank()) {
                throw new IllegalArgumentException("The option -hb contains an empty address: " + httpBind);
            }
            result.add(a.trim());
        }
        return result;
    }

    /**
     * @return true if the options -tc and -tk are set
     * @throws IllegalArgumentException if only one of the two options is set
     */
    public boolean tlsEnabled() {
        boolean cert = tlsCert != null && !tlsCert.isBlank();
        boolean key = tlsKey != null && !tlsKey.isBlank();
        if (cert != key) {
            throw new IllegalArgumentException("Use the options -tc and -tk together.");
        }
        return cert;
    }

    /**
     * Gives the database password from the file (-pf) or from the command
     * line (-p).
     *
     * @return the password
     * @throws IOException if the password file is not readable
     */
    public String password() throws IOException {
        if (dbPasswordFile == null || dbPasswordFile.isBlank()) {
            if (dbPassword != null && !dbPassword.isEmpty()) {
                logger.warn(Kv.msg("The database password is on the command line. Other users can see it. Use the option -pf."));
            }
            return dbPassword;
        }
        return readPasswordFile(Path.of(dbPasswordFile));
    }

    /**
     * Reads the first line of a password file. Writes a warning if the group
     * or other users have permissions for the file.
     *
     * @param file the file
     * @return the first line without the line end
     * @throws IOException if the file is not readable
     */
    static String readPasswordFile(Path file) throws IOException {
        try {
            Set<PosixFilePermission> perms = Files.getPosixFilePermissions(file);
            Set<PosixFilePermission> tooOpen = EnumSet.of(
                    PosixFilePermission.GROUP_READ, PosixFilePermission.GROUP_WRITE, PosixFilePermission.GROUP_EXECUTE,
                    PosixFilePermission.OTHERS_READ, PosixFilePermission.OTHERS_WRITE, PosixFilePermission.OTHERS_EXECUTE);
            tooOpen.retainAll(perms);
            if (!tooOpen.isEmpty()) {
                logger.warn(Kv.msg("The password file has too many permissions. Set the mode to 0600.",
                        "file", file, "permissions", java.nio.file.attribute.PosixFilePermissions.toString(perms)));
            }
        } catch (UnsupportedOperationException e) {
            // The file system has no POSIX permissions.
        }
        String content = Files.readString(file, StandardCharsets.UTF_8);
        int nl = content.indexOf('\n');
        String line = nl < 0 ? content : content.substring(0, nl);
        return line.endsWith("\r") ? line.substring(0, line.length() - 1) : line;
    }
}
