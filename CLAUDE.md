# CLAUDE.md

Instructions for Claude Code in this repository. README.md gives the
information for users. This file tells you how to work on the code.


## Project

knx-logger receives KNX group telegrams (Calimero), writes them into MariaDB,
and gives German web pages, a REST API and live updates (SSE). `knx-send` is a
command line tool in the same jar. It sends test telegrams.

The service operates on two hosts:

| Host | OS | Java | KNX | Start |
|---|---|---|---|---|
| OmniOS | OmniOS CE r151058 | OpenJDK 21 (`/usr/jdk/openjdk21.0`) | tunnel (`-g`) | SMF, `src/main/svcadm/`, user `knx-logger` |
| Linux | with RPM | `java-21-openjdk-headless` | multicast (`-m`) | systemd, `src/main/systemd/`, user `knx-logger` |

On the two hosts, the service operates as the user `knx-logger`, not as
root. Do not add a function that only root can do. On Linux, the systemd unit
gives only `CAP_NET_BIND_SERVICE` (HTTPS on port 443 on ds10).

ds10 (Linux) uses HTTPS with a Let's Encrypt certificate (certbot). README.md,
section "HTTPS with Let's Encrypt", has the procedure.

Java 21 is the maximum, because OmniOS r151058 has no newer JDK. Do not use
APIs after Java 21. The Maven build uses the compiler option `--release 21`.


## Commands

```
export JAVA_HOME=/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home   # macOS, Homebrew
mvn test       # unit tests, no database
mvn verify     # unit tests and integration tests, local MariaDB is necessary
mvn package    # shaded jar and RPM in target/
```

Start the local MariaDB for `mvn verify`:

```
brew services run mariadb
```

The database `knx_test` and the user `knx_test` (password `knx_test`) are
necessary. README.md, section "Tests", has the SQL. The integration tests remove
all tables in this database.

Start the service on the Mac without a KNX bus (multicast on loopback):

```
java -jar target/MyKnxReader-2.1-jar-with-dependencies.jar -m -i lo0 -a 1.1.250 \
  -j 'jdbc:mariadb://127.0.0.1:3306/knx_test?sslMode=disable' -u knx_test -pf <file> \
  -f src/test/resources/ga-sample.csv -hb 127.0.0.1 -hp 18980
JAVA=java KNX_LOGGER_JAR=target/MyKnxReader-2.1-jar-with-dependencies.jar \
  sh src/main/scripts/knx-send -m -i lo0 -a 1.1.23 -t 1.001 1/0/2 ein
```


## Code structure

Package `de.mieslinger.myknxreader`:

| Package | Classes | Task |
|---|---|---|
| (root) | `KnxLogger`, `KnxLoggerService`, `Config`, `KnxSend` | main classes, start sequence, options |
| `ga` | `GroupAddressFile`, `GaCatalog`, `GaEntry`, `DptIds`, `Pairing` | read the ETS export, find the switch pairs and dimmer pairs, put them together as lights |
| `knx` | `CalimeroBus`, `KnxBus`, `DptCodec`, `Telegram`, `TelegramHub`, `ValueCache` | KNX connection, change of values to and from telegram data, telegram hub |
| `db` | `Schema`, `DbWriter`, `TelegramStore`, `DbConfig`, `DbWait` | tables, database writer, queries of the debug pages, wait for the database at the start |
| `web` | `WebServer`, `ApiServlet`, `PageServlet`, `Pages`, `DebugPages`, `LiveEvents`, `Json`, `Html`, `PemKeys`, `TlsReloader` | Jetty 12, REST API, HTML pages, SSE, HTTPS with PEM files and reload without restart |
| `log` | `Rfc5424Formatter`, `Kv`, `LogSetup` | log format RFC 5424 with key=value pairs |

Flow of a telegram: `CalimeroBus` makes a `Telegram` and gives it to
`TelegramHub`. The hub gives it to `ValueCache`, `DbWriter` (own queue and
own Java thread) and `LiveEvents` (SSE). A PUT on the REST API sends the telegram and
gives a local `Telegram` to the hub, because Calimero does not give own
telegrams to the listener.

If the KNX connection closes, the service stops with exit code 1. systemd or
SMF starts it again. Do not add a loop that connects again. Version 1.x has
the same procedure.


## Rules

### Language

- Code comments, Javadoc, README.md, CLAUDE.md, commit messages and log
  messages: English in ASD-STE100 (Simplified Technical English). Use the
  skill `asd-ste100` and examine new text with its `ste_check.py`.
- Web pages, REST error texts (`{"error": ...}`) and the output of `knx-send`:
  German, because the names in the ETS file are German.
- ASCII only in code and scripts. German UI texts keep their umlauts.

### Log messages

Write each log message with `Kv.msg()`:

```java
logger.warn(Kv.msg("The service cannot send a telegram.", "dst", ga, "error", e.getMessage()));
```

The text is one STE sentence. Put the values into key=value pairs, not into
the text. Do not use `{}` placeholders for own messages.

### Private data

- The real ETS export of the house is a `ga-*.csv` file in the top directory.
  Do not write its file name into git, because the name contains the address.
  It contains names of persons. `.gitignore` does not include `/*.csv` in git.
  Do not add it to git. Do not copy its names into code, tests, README or
  commit messages.
- Tests use `src/test/resources/ga-sample.csv` (synthetic, ISO-8859-1, CRLF).
  `TestData` gives its content. If you change the file, change the counts
  in the tests.
- The repository on GitHub is public.

### Database

- All DDL statements use a new connection (`Schema`). This prevents a problem
  with MariaDB 10.8.3 on OmniOS (commit 80f9690).
- A change of `knx_log` must operate on a large table of version 1.x: use
  instant ADD COLUMN, and add indexes with `ALGORITHM=INPLACE, LOCK=NONE`.
  `StartupIT` tests the update from 1.x.
- Table names of data tables come from `Schema.dataTableName()` only. It
  examines the name. Thus no user text goes into SQL.

### Pair rules

- The suffixes are constants in `Pairing`. README.md, section "Pairs and
  lights", and the page "Nicht konform" show them. Change the three places
  together.
- The real ETS file has more name variants than the rules. Before you add a
  suffix, count the effect with the real file (local only) and do not write
  its names into git.

### Tests

- `*Test.java`: unit tests (surefire). No network, no database.
- `*IT.java`: integration tests (failsafe) with MariaDB. Do not use H2 or
  mocks for the database.
- `FakeBus` replaces the KNX bus. `MulticastIT` uses KNXnet/IP routing with
  Calimero on the loopback interface.
- Do `mvn verify` before each commit.
- `src/test/resources/tls/` contains self-signed test certificates and keys
  (CN=localhost, valid until 2126). They are for tests only.


## Pitfalls (VERIFIED)

- MariaDB Connector/J 4.0 uses TLS by default (`sslMode=verify-full`). A local
  server without TLS must have `?sslMode=disable` in the JDBC URL.
- Calimero 2.6 formats numbers with the locale of the JVM (`23,1 %`,
  `4.000 K`). It does not decrease the decimals of a 2-byte float
  (`249.92000000000002 ppm`).
  `DptCodec` formats the numbers itself. Do not use `DPTXlator.getValue()`
  for numeric types.
- Calimero `DPTXlatorBoolean.setValue("1")` gives an error. `DptCodec` maps
  0, 1, ein, aus, on, off, true and false.
- Calimero 3.0 is a milestone only (2026-11) and has the new package
  `io.calimero`. Stay at 2.6 until a release is available.
- The shade plugin merges `META-INF/services` (JDBC driver, slf4j provider,
  Jetty). Do not change to the assembly plugin.
- cli-parser uses the field name as long option and `alias` as short option.
  Keep the short options of version 1.x (`-g`, `-j`, `-u`, `-f`, `-cs`, `-hp`).
- Before you use a Calimero, Jetty or Jackson 3 API, examine the jar with
  `javap`. Jackson 3 changed names (`isString()`, `stringValue()`,
  package `tools.jackson`).


## Not tested

- The systemd unit, the RPM scripts (`src/main/rpm/`, user `knx-logger`), the
  certbot deploy hook and the SMF method are not tested on a Linux or OmniOS
  host by the tests. The Mac has no
  systemd, no rpm and no SMF.
- `app.js` is not tested in a browser by the tests. `ServiceIT` tests the
  HTML and the SSE stream, not the script.
