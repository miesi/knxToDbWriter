# knx-logger

knx-logger receives KNX group telegrams and writes them into MariaDB. It also
gives web pages and a REST API. The web pages show the lights and the sensor
values of the house. You can set the lights on and off. The debug pages show
which device sent which value, and when.

```
KNX bus --(KNXnet/IP tunnel or multicast)--> knx-logger --> MariaDB (knx_log, data_*)
                                                 |
                                                 +--> REST API  /api/ga/...
                                                 +--> web pages /, /ga, /debug/...
                                                 +--> live updates /api/events (SSE)
```

The service operates on Linux (RPM, systemd) and on OmniOS r151058 (SMF).
OpenJDK 21 is necessary.


## Contents

- [First steps](#first-steps)
- [Command line options](#command-line-options)
- [The ETS group address file](#the-ets-group-address-file)
- [Web pages](#web-pages)
- [REST API](#rest-api)
- [knx-send: send test telegrams](#knx-send-send-test-telegrams)
- [Database](#database)
- [HTTPS with Let's Encrypt](#https-with-lets-encrypt)
- [Database at the start](#database-at-the-start)
- [Log format](#log-format)
- [Installation on Linux](#installation-on-linux)
- [Installation on OmniOS](#installation-on-omnios)
- [Tests](#tests)
- [Versions](#versions)
- [Known limits](#known-limits)


## First steps

1. Make the jar and the RPM:

   ```
   export JAVA_HOME=/path/to/openjdk-21
   mvn package
   ```

   The result is `target/MyKnxReader-2.1-jar-with-dependencies.jar` and
   `target/MyKnxReader-2.1-1.noarch.rpm`.

2. Make the database and the user:

   ```
   mariadb -e "CREATE DATABASE knx CHARACTER SET utf8mb4;
               CREATE USER 'knx'@'localhost' IDENTIFIED BY 'secret';
               GRANT ALL ON knx.* TO 'knx'@'localhost';"
   ```

3. Put the password into a file with mode 0600:

   ```
   install -m 0600 /dev/null /etc/knx-logger/db.password
   echo 'secret' > /etc/knx-logger/db.password
   ```

4. Export the group addresses from ETS (see
   [The ETS group address file](#the-ets-group-address-file)) to
   `/etc/knx-logger/ga.csv`.

5. Start the service. This example uses the KNXnet/IP tunnel:

   ```
   java -jar target/MyKnxReader-2.1-jar-with-dependencies.jar \
       -g 192.168.178.1 \
       -j 'jdbc:mariadb://localhost:3306/knx?sslMode=disable' \
       -u knx -pf /etc/knx-logger/db.password \
       -f /etc/knx-logger/ga.csv
   ```

6. Open `http://<host>:8980/` in a web browser.

The service makes the tables at the first start.


## Command line options

Show all options with `java -jar knx-logger.jar -h`.

| Option | Default | Description |
|---|---|---|
| `-g` | `192.168.178.1` | KNX IP interface for the KNXnet/IP tunnel (UDP port 3671) |
| `-m` | off | Use KNXnet/IP routing (multicast 224.0.23.12), not the tunnel |
| `-i` | `ifc0` | Network interface for multicast, for example `eth0` |
| `-a` | `1.1.1` | Individual address of the service for multicast. Use an address that no device uses. |
| `-j` | `jdbc:mariadb://localhost:3306/knx_test_db?sslMode=disable` | JDBC URL |
| `-c` | `org.mariadb.jdbc.Driver` | JDBC driver class |
| `-u` | `testUser` | Database user |
| `-pf` | - | File with the database password in the first line. Set the mode to 0600. |
| `-p` | empty | Database password. Other users can see it with `ps`. Use `-pf`. |
| `-f` | `/etc/knx-logger/ga.csv` | ETS group address export |
| `-cs` | `ISO-8859-1` | Character set of the group address file |
| `-hb` | `0.0.0.0` | Bind addresses of the web server, with commas between them, for example `10.2.215.25,2001:470:1f0b:10cc::23:12`. With `127.0.0.1`, only this host can connect. |
| `-hp` | `8980` | Port of the web server. With `-tc` and `-tk`, this port uses HTTPS. |
| `-tc` | - | File with the TLS certificate chain (PEM), for example `fullchain.pem` from certbot. See [HTTPS](#https-with-lets-encrypt). |
| `-tk` | - | File with the TLS private key (PEM, PKCS#8), for example `privkey.pem` from certbot |
| `-dw` | `60` | Maximum time in seconds to wait for the database at the start. 0 = no wait. |
| `-rm` | `6` | Retention time of the table `knx_log` in months |
| `-d` | off | Write a debug message for each telegram |

Use `-tc` and `-tk` together, or not at all. With the two options, the
service gives HTTPS only. It does not give HTTP.

The service has no authentication. Each device that can connect to the HTTP
port can set the lights on and off. Use `-hb` or a firewall to limit the
access.


## The ETS group address file

Export the group addresses in ETS:

1. In the window "Group Addresses", select "Export Group Addresses".
2. Select the format "CSV", "3/1 ... (Name/Address)", separator ";", no header.
3. Keep the character set ISO-8859-1 (option `-cs`).

Example of the file:

```
"EG"; ; ;"1/-/-";"";"";"";"";"Auto"
 ;"Licht"; ;"1/0/-";"";"";"";"";"Auto"
 ; ;"Flur oben - Schalten";"1/0/9";"";"";"Flur Licht Treppe";"DPST-1-1";"Auto"
 ; ;"Flur oben - Status";"1/0/10";"";"";"";"DPST-1-1";"Auto"
```

The service uses these columns: main group, middle group, name, address,
description and datapoint type (DPT). A DPT without a subtype (`DPT-9`) gets
the subtype 001. The service then shows the value without a unit, because the
unit of subtype 001 can be incorrect.

The service does not write telegrams to an address without a DPT into the
data tables. The table `knx_log` and the debug pages show these telegrams
with the data as hexadecimal digits (`0x01`).

### Pairs and lights

The overview page shows the lights of the house. A light has a switch pair, a
dimmer pair or the two pairs. All rules apply in one middle group:

- The text in front of the suffix (the label) is the same.
- Upper case and lower case letters are different.
- Each name is in the middle group one time only.
- The two addresses have a DPT.

Switch pair:

- The command name ends with `" - Schalten"`. The status name ends with
  `" - Status"`.
- If no `" - Schalten"` address is available, a name without a suffix is the
  command address.

Dimmer pair (brightness in percent):

- The command name ends with `" - Dimmen absolut"` or
  `" - Dimmen absolut (Helligkeit)"`.
- The status name ends with `" - Status Dimmwert"`, `" - Status dimmen"` or
  `" - Dimmer Status (%)"`.
- The two addresses have DPT 5.

A switch pair and a dimmer pair with the same label are one light, and one
row on the overview page.

Examples:

| Names | Result |
|---|---|
| `"Flur oben - Schalten"` (1/0/9), `"Flur oben - Status"` (1/0/10) | switch pair "Flur oben" |
| `"Flur oben"` (1/0/9), `"Flur oben - Status"` (1/0/10) | switch pair "Flur oben" |
| `"Wohnen - Dimmen absolut"` (1/1/3), `"Wohnen - Status Dimmwert"` (1/1/4) | dimmer pair "Wohnen" |
| `"Wohnen - Dimmen absolut (% KW)"` | no pair. This is the color temperature. |

The page "Nicht konform" shows all other addresses, and why they are not part
of a pair. The suffixes are in the class `Pairing`. To add a suffix, change
the class.

Do not put the group address file of your house into git. It contains names of persons
and rooms. The file `.gitignore` does not include `*.csv` in the top directory in git. The
tests use the synthetic file `src/test/resources/ga-sample.csv`.


## Web pages

The web pages are in German, because the names in the ETS file are German.

| Path | Content |
|---|---|
| `/` | Overview: all lights. A switch pair has the buttons "Ein" and "Aus" (DPT 1) or a number field (DPT 5). A dimmer pair has a number field for the brightness in percent. The status changes live. |
| `/ga` | All group addresses with the last value, the time and the device. A click on an address opens its debug page. |
| `/nicht-konform` | The addresses that are not part of a pair, and why |
| `/geraete` | The devices that sent telegrams in the last days (`?tage=7`) |
| `/debug/ga/1/0/10` | All telegrams to this address: time, type, device, value, data |
| `/debug/geraet/1.1.23` | All telegrams from this device: time, type, group address, name, value |
| `/status` | KNX connection, database, counters, version |
| `/search?dst_addr=...` | Page of version 1.x. It sends the browser to the debug page. |

The debug pages read the table `knx_log`. The URL parameters are:

| Parameter | Example | Description |
|---|---|---|
| `von`, `bis` | `2026-11-27T02:00` | Time range. `bis` is not included. |
| `sort` | `zeit`, `typ`, `geraet`, `ga`, `name`, `wert` | Sort column |
| `richtung` | `auf`, `ab` | Ascending or descending |
| `limit` | `1000` | Maximum number of rows (maximum 20000) |
| `geraet` / `ga` | `1.1.23` / `1/0/9` | Filter for the device or the group address |

A click on a column header sorts the table. JavaScript is not necessary for this.

Example: was the light in the bedroom on between 02:00 and 04:00?

```
http://<host>:8980/debug/ga/1/0/10?von=2026-11-27T02:00&bis=2026-11-27T04:00
```

The page shows the last value before 02:00 and all telegrams in the time range.

### Live update

The pages `/`, `/ga` and `/debug/ga/...` use `/static/app.js` (about 100
lines). The script opens `/api/events` (Server-Sent Events). For each
telegram, it changes the values on the page. The browser connects again
automatically after a connection loss. The label at the top right shows "live"
or "getrennt".


## REST API

### Read a value

```
curl http://<host>:8980/api/ga/5/2/0
```

```json
{
  "groupAddress": "5/2/0",
  "name": "Wohnen CO2",
  "mainGroup": "Sensorwerte",
  "middleGroup": "CO2/VOC",
  "description": "",
  "dpt": "9.008",
  "formatted": "780.8 ppm",
  "value": 780.8,
  "asdu": "34c4",
  "timestamp": "2026-11-27T10:15:30.123+01:00",
  "source": "1.1.23",
  "type": "write"
}
```

| Field | Description |
|---|---|
| `groupAddress` | The group address |
| `name`, `mainGroup`, `middleGroup`, `description` | From the ETS file. `null` if the file does not contain the address. |
| `dpt` | Datapoint type in KNX notation, for example `"9.008"` |
| `formatted` | The value with the unit, for example `"780.8 ppm"` |
| `value` | A number for numeric types, the same text as `formatted` for all other types |
| `asdu` | The data of the telegram as hexadecimal digits |
| `timestamp` | The time of the last telegram (ISO 8601) |
| `source` | The individual address of the device that sent the last telegram |
| `type` | `write` or `response` |

The value fields are `null` until the service receives a telegram for the
address. At the start, the service reads the last value of each address from
`knx_log`. It does not send read requests to the bus.

Value types:

| DPT | `value` | Example |
|---|---|---|
| 1.x, 2.x | integer | `1` (on), `0` (off) |
| 5.001, 5.003 | number, 1 decimal | `23.1` |
| 5.x, 6.x, 7.x, 8.x, 12.x, 13.x, 17.x, 20.x | integer | `4000` |
| 9.x | number, a maximum of 2 decimals | `21.5` |
| 14.x | number | `230` |
| all other types (3, 10, 11, 16, 18, 19, 232, 249, ...) | text, the same as `formatted` | `"Hallo"` |

Other read requests:

```
curl http://<host>:8980/api/ga          # all addresses
curl http://<host>:8980/api/ga/1        # main group 1
curl http://<host>:8980/api/ga/1/0      # middle group 1/0
```

### Set a value

`PUT` sets the value of the group address. This is correct REST, because the
operation is idempotent: two times "on" gives the same result as one time "on".

```
curl -X PUT -H 'Content-Type: application/json' -d '{"value": 1}'  http://<host>:8980/api/ga/1/0/9
curl -X PUT -H 'Content-Type: application/json' -d '{"value": 0}'  http://<host>:8980/api/ga/1/0/9
curl -X PUT -H 'Content-Type: application/json' -d '{"value": 23}' http://<host>:8980/api/ga/2/0/66
```

DPT 1 accepts `1`, `0`, `true`, `false`, `"ein"`, `"aus"`, `"on"` and `"off"`.
The service sends a GroupValueWrite and answers with `202 Accepted` and the
JSON of the address. KNX does not tell the service if the actuator changed
its condition. The status address shows the new condition.

| Status | Cause |
|---|---|
| 202 | The service sent the telegram |
| 400 | The JSON or the value is not correct for the DPT (for example 300 for DPT 5.001) |
| 404 | The ETS file does not contain the address |
| 409 | The address has no DPT. The service cannot change the value into telegram data. |
| 502 | The send operation was not successful |
| 503 | No connection to the KNX bus |

The error body is `{"error": "<German text>"}`.

The service writes its own telegrams into `knx_log` with its own individual
address as the source. Thus the debug pages show the telegrams from the REST
API.

### Live updates

```
curl -N http://<host>:8980/api/events
```

```
event: telegram
data: {"groupAddress":"1/0/10","name":"Flur oben - Status",...,"value":1,...}
```

Each telegram with a value gives one SSE message. The data has the same format as
`GET /api/ga/...`.


## knx-send: send test telegrams

`knx-send` sends group telegrams. Use it for tests of the service. The tool is in
the same jar. The RPM installs the script `/opt/knx-logger/knx-send`.

```
knx-send [options] <group address> <value>
knx-send [options] -r <group address>
```

| Option | Description |
|---|---|
| `-m -i <interface> -a <address>` | Multicast on the interface. `-a` is the source address. With `-a`, the tool can simulate a device. |
| `-g <host>` | KNXnet/IP tunnel. The KNX IP interface sets the source address. |
| `-t <dpt>` | Datapoint type, for example `1.001`, `9.001` or `DPST-9-1` |
| `-f <file>` | ETS file. The tool uses the DPT of the address from this file. |
| `-r` | Send a read request and show the response |
| `-w <s>` | Time to wait for the response (default 3 s) |

Examples:

```
# simulate device 1.1.23: set 1/0/9 on
knx-send -m -i eth0 -a 1.1.23 -t 1.001 1/0/9 ein

# temperature 21.5 degrees Celsius, DPT from the ETS file
knx-send -m -i eth0 -a 1.1.24 -f /etc/knx-logger/ga.csv 5/0/1 21,5

# read the status through the tunnel
knx-send -g 192.168.178.1 -t 1.001 -r 1/0/10
```

Output: `Gesendet: 1/0/9 (1.001) = on, Wert 1, ASDU 01, Quelle 1.1.23`

Exit codes: 0 sent or response received, 1 incorrect arguments or value, 2 no
response, 3 connection error.

CAUTION: the tunnel sends to the KNX bus of the house. The lights come on or go off.

For a test on one host without a bus, use multicast on the loopback interface
(macOS `lo0`, Linux `lo`). Start the service with `-m -i lo0` and send with
`knx-send -m -i lo0`.


## Database

### Tables

| Table | Content |
|---|---|
| `knx_log` | One row for each telegram: `ts`, `src_addr`, `dst_addr`, `dst_desc`, `dpt`, `value` (formatted, a maximum of 40 characters), `ev_type` (`write`, `read`, `response`), `asdu` |
| `data_<ga>_<dpt>` | One table for each address with a numeric DPT (5, 6, 7, 8, 9, 12, 13, 14), for example `data_5_0_2_9_001`. Columns `ts`, `value`. |

The service removes each row in `knx_log` after the retention time (`-rm`,
default 6 months). The cleanup operates one time each hour. The data
tables have no retention time.

`knx_log` also contains read requests (`ev_type = 'read'`, empty value) and
telegrams to addresses that are not in the ETS file (`dst_desc` is NULL).

### Update from version 1.x

At the first start, version 2.0 changes the table `knx_log`:

1. It adds the columns `ev_type` and `asdu`. MariaDB does this immediately
   (instant ADD COLUMN).
2. It adds the indexes `dst_ts (dst_addr, ts)` and `src_ts (src_addr, ts)`
   (online, `ALGORITHM=INPLACE, LOCK=NONE`). On a large table, this can
   continue for some minutes. The service receives no telegrams during this time.

The rows of version 1.x have `ev_type` NULL. The pages show them as "Schreiben".

Change the start options:

- `-j jdbc:mysql://...` becomes `-j jdbc:mariadb://...?sslMode=disable`
- `-c com.mysql.jdbc.Driver` becomes `-c org.mariadb.jdbc.Driver`, or remove `-c`
- `-p <password>` becomes `-pf /etc/knx-logger/db.password`

If you keep the values of version 1.x, the service changes them and writes a warning.

In version 1.x, the SMF method and the systemd unit contained the options.
In version 2.0, these files read the options from a configuration file. Write
your options into this file before the update.

On Linux, version 1.x operated as root. Version 2.0 operates as the user
`knx-logger` (see [Installation on Linux](#installation-on-linux)).

### TLS

MariaDB Connector/J 4.0 uses TLS by default (`sslMode=verify-full`). A server
without TLS refuses the connection. For a server on the same host, add
`?sslMode=disable` to the JDBC URL. For a server on a different host,
configure TLS on the server.


## HTTPS with Let's Encrypt

With the options `-tc` and `-tk`, the web server uses HTTPS on the port `-hp`.
The service does not give HTTP on a second port.

- The certificate file contains the server certificate and the intermediate
  certificates (PEM), for example `fullchain.pem`.
- The key file contains the private key in PKCS#8 format (PEM, first line
  `-----BEGIN PRIVATE KEY-----`). RSA and EC keys are possible. certbot
  writes this format. The service does not accept the format PKCS#1
  (`-----BEGIN RSA PRIVATE KEY-----`).
- At the start, the service examines the two files. If it cannot read them,
  or if the key is not the key of the certificate, the service stops with
  exit code 1.
- Each minute, the service examines the time of change and the size of the
  two files. If they changed, the service reads them again and uses the new
  certificate for new connections. No restart is necessary. If the new files
  are not correct, the service keeps the old certificate, writes a warning
  and tries again after one minute.

### Example: ds10 with certbot

The web server operates on its own name and its own IP addresses:

| Item | Value |
|---|---|
| Name | `knx.bs.wzt.de.k2.ai` |
| IPv4 | `10.2.215.25` (A record) |
| IPv6 | `2001:470:1f0b:10cc::23:12` (AAAA record, reachable from the internet for the certbot HTTP challenge) |
| Port | 443 |

1. Add the two IP addresses to the network interface and the DNS records.
2. Get the certificate. certbot operates its own web server on port 80 of
   the IPv6 address (`--standalone`). Port 80 of this address must be free:

   ```
   certbot certonly --standalone --preferred-challenges http \
       --http-01-address 2001:470:1f0b:10cc::23:12 -d knx.bs.wzt.de.k2.ai
   ```

3. Set the name of the certificate in `/etc/sysconfig/knx-logger`, and the
   options:

   ```
   KNX_LOGGER_TLS_LINEAGE=/etc/letsencrypt/live/knx.bs.wzt.de.k2.ai
   KNX_LOGGER_OPTS="... -hb 10.2.215.25,2001:470:1f0b:10cc::23:12 -hp 443 -tc /etc/knx-logger/tls/fullchain.pem -tk /etc/knx-logger/tls/privkey.pem"
   ```

4. Copy the certificate one time with the deploy hook of the RPM:

   ```
   RENEWED_LINEAGE=/etc/letsencrypt/live/knx.bs.wzt.de.k2.ai \
       /etc/letsencrypt/renewal-hooks/deploy/knx-logger.sh
   ```

5. Restart the service: `systemctl restart knx-logger`

The service operates as the user `knx-logger` and cannot read
`/etc/letsencrypt/live` (the keys have mode 0600). The deploy hook
`/etc/letsencrypt/renewal-hooks/deploy/knx-logger.sh` (from the RPM) copies
the key and the certificate chain to `/etc/knx-logger/tls/` (owner root,
group `knx-logger`, mode 0640). certbot starts the hook after each renewal.
The hook does nothing for other certificates, and it does not restart the
service. The service finds the new files in one minute.

The systemd unit gives the capability `CAP_NET_BIND_SERVICE` to the service.
Thus the user `knx-logger` can use port 443.


## Database at the start

At the start, the service waits for the database for a maximum of `-dw`
seconds (default 60). It tries to connect each 5 seconds. Thus the service
can start before MariaDB, for example after a reboot.

- A connection error (no server on the port, network error) causes a new
  try.
- Other errors cause a stop immediately, for example an incorrect password
  or an unknown database. A wait does not correct these errors.
- If the database is not available after `-dw` seconds, the service stops
  with exit code 1. systemd starts it again after 5 seconds.


## Log format

The service writes one line in the format of RFC 5424 for each log message to
stdout. systemd and SMF write stdout into their log. The MSG part contains
key=value pairs:

```
<14>1 2026-11-27T10:15:30.123456+01:00 knxhost knx-logger 4711 DbWriter - msg="The database writer is connected." url=jdbc:mariadb://localhost:3306/knx?... failed_attempts=0
<12>1 2026-11-27T10:15:31.002000+01:00 knxhost knx-logger 4711 ApiServlet - msg="The service cannot send a telegram." dst=1/0/9 error="..."
```

- PRI: facility 1 (user). Severity 3 (error), 4 (warning), 6 (info), 7 (debug).
- MSGID: the simple class name.
- STRUCTURED-DATA: always `-`.
- A value with a space, a quotation mark or an equal sign is between quotation marks.
- An exception adds `exception="..."` and `stack="..."` on the same line.

`-d` writes a debug line for each telegram.


## Installation on Linux

1. Install the RPM:

   ```
   dnf install ./MyKnxReader-2.1-1.noarch.rpm
   ```

   The RPM installs these files. `java-21-openjdk-headless` is necessary.

   | File | Content |
   |---|---|
   | `/opt/knx-logger/knx-logger.jar` | The service and knx-send |
   | `/opt/knx-logger/knx-send` | Script for knx-send |
   | `/usr/lib/systemd/system/knx-logger.service` | systemd unit |
   | `/etc/sysconfig/knx-logger` | Options (`KNX_LOGGER_OPTS`). An update does not replace this file. |
   | `/etc/knx-logger/` | Directory for `ga.csv` and `db.password` (owner root, group `knx-logger`, mode 0750) |

   The RPM makes the system user and group `knx-logger`. The service
   operates as this user. It does not need root, because multicast and
   port 8980 need no privileges. A port below 1024 (`-hp`) does not operate.

2. Put the ETS file into `/etc/knx-logger/ga.csv`. The group `knx-logger`
   must have read permission:

   ```
   chgrp knx-logger /etc/knx-logger/ga.csv
   chmod 0640 /etc/knx-logger/ga.csv
   ```

3. Put the password into `/etc/knx-logger/db.password`. The owner must be
   `knx-logger`, the mode must be 0600:

   ```
   install -m 0600 -o knx-logger -g knx-logger /dev/null /etc/knx-logger/db.password
   echo 'secret' > /etc/knx-logger/db.password
   ```

   If the two files are there before the installation (update from 1.x), the
   RPM changes the owner and the group.
4. Change the options in `/etc/sysconfig/knx-logger`. The default uses
   multicast on `eth0`.
5. Start the service:

   ```
   systemctl enable --now knx-logger
   journalctl -u knx-logger -f
   ```

If the KNX connection stops, the service stops. systemd starts it again
after 5 seconds (`Restart=always`).

The unit starts `/usr/lib/jvm/jre-21/bin/java`, not `/usr/bin/java`. On a
host with more than one Java version, `/usr/bin/java` can point to an
older version (`alternatives`). Then the service cannot start
(`UnsupportedClassVersionError`).

systemd stops the restarts if the service stops 5 times in 200 seconds.
With the database wait (`-dw 60`), one failed start takes more than 60
seconds. Thus systemd tries again until the database is available.


## Installation on OmniOS

1. Install OpenJDK 21:

   ```
   pkg install runtime/java/openjdk21
   ```

   The package installs `/usr/jdk/openjdk21.0/bin/java`.

2. Make the user and the group `knx-logger`. The service operates as this
   user, not as root:

   ```
   groupadd knx-logger
   useradd -g knx-logger -d /opt/knx-logger -s /bin/false -c "KNX logger service" knx-logger
   ```

   `useradd` writes a warning, because the name has more than 8 characters.
   illumos accepts names with a maximum of 32 characters. You can ignore the
   warning.

3. Put the files into these directories. The user `knx-logger` can read the
   files in `/etc/knx-logger`, other users cannot:

   ```
   mkdir -p /opt/knx-logger /etc/knx-logger
   chown root:knx-logger /etc/knx-logger
   chmod 0750 /etc/knx-logger
   cp MyKnxReader-2.1-jar-with-dependencies.jar /opt/knx-logger/knx-logger.jar
   cp src/main/scripts/knx-send /opt/knx-logger/knx-send
   cp src/main/svcadm/knx-logger /lib/svc/method/knx-logger
   chmod 0555 /lib/svc/method/knx-logger /opt/knx-logger/knx-send
   cp src/main/svcadm/knx-logger.conf /etc/knx-logger/knx-logger.conf
   cp ga.csv /etc/knx-logger/ga.csv
   chown root:knx-logger /etc/knx-logger/knx-logger.conf /etc/knx-logger/ga.csv
   chmod 0640 /etc/knx-logger/knx-logger.conf /etc/knx-logger/ga.csv
   touch /etc/knx-logger/db.password
   chown knx-logger:knx-logger /etc/knx-logger/db.password
   chmod 0600 /etc/knx-logger/db.password
   ```

4. Put the password into `/etc/knx-logger/db.password`.
5. Change the options in `/etc/knx-logger/knx-logger.conf`. The default uses
   the tunnel to `192.168.178.1`.
6. Import the manifest and start the service:

   ```
   svccfg import src/main/svcadm/knx-logger.xml
   svcadm enable network/knx-logger
   tail -f $(svcs -L network/knx-logger)
   ```

For `knx-send` on OmniOS, set `JAVA=/usr/jdk/openjdk21.0/bin/java`.

Update from version 1.x: version 1.x operated as root. Do steps 2 and 3 for
the user and the permissions. Then import the new manifest again
(`svccfg import`) and restart the service (`svcadm restart network/knx-logger`).


## Tests

| Command | Tests | Necessary |
|---|---|---|
| `mvn test` | Unit tests (`*Test.java`): ETS file, pairs, DPT conversion, JSON, HTML, log format | nothing |
| `mvn verify` | Also integration tests (`*IT.java`): full service with MariaDB, HTTP, SSE, debug pages, update from 1.x, multicast on loopback with knx-send | MariaDB |

Prepare the MariaDB for the integration tests:

```
mariadb -e "CREATE DATABASE knx_test CHARACTER SET utf8mb4;
            CREATE USER 'knx_test'@'localhost' IDENTIFIED BY 'knx_test';
            CREATE USER 'knx_test'@'127.0.0.1' IDENTIFIED BY 'knx_test';
            GRANT ALL ON knx_test.* TO 'knx_test'@'localhost';
            GRANT ALL ON knx_test.* TO 'knx_test'@'127.0.0.1';"
```

CAUTION: the integration tests remove all tables in the test database. The
database name must contain "test".

Use a different database with:

```
mvn verify -Dknx.test.jdbc.url='jdbc:mariadb://dbhost:3306/my_test?sslMode=disable' \
           -Dknx.test.jdbc.user=me -Dknx.test.jdbc.password=secret
```

For the multicast test, a loopback interface with multicast is necessary. Without it, the
test is skipped.


## Versions

| Version | Content |
|---|---|
| 2.1 | HTTPS with PEM files (`-tc`, `-tk`) and reload of the certificate without a restart, certbot deploy hook, more than one bind address (`-hb`), wait for the database at the start (`-dw`), systemd unit with `jre-21` and `CAP_NET_BIND_SERVICE` |
| 2.0 | REST API, web pages with live update, debug pages, `knx-send`, MariaDB Connector/J 4, Java 21, switch and dimmer pairs, operation as user `knx-logger` |
| 1.x | Telegrams to MariaDB, search page |


## Known limits

- The service has no authentication (see [Command line options](#command-line-options)).
- The column `ts` has the type TIMESTAMP. MariaDB before 11.5 accepts values
  until 2038-01-19 only.
- Calimero writes the texts of some types in English (`on`, `off`,
  `increase 3 steps`). The pages show "Ein" and "Aus" for DPT 1.
- The resolution of a 2-byte float (DPT 9) is small. 781 ppm becomes 780.8 ppm.
- The service does not answer read requests from the bus. It is not a KNX
  device.
- The overview page uses only the pair rules. Dimmers with other names, color
  temperature, colors and blinds are not on the overview. The page
  "Nicht konform" shows them. You can set them with the REST API.


## License

MIT, see `LICENSE`.
