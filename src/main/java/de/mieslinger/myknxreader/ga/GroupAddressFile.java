/*
 * SPDX-License-Identifier: MIT
 * Copyright 2026 Thomas Mieslinger
 */
package de.mieslinger.myknxreader.ga;

import com.opencsv.CSVParser;
import com.opencsv.CSVParserBuilder;
import com.opencsv.CSVReader;
import com.opencsv.CSVReaderBuilder;
import com.opencsv.exceptions.CsvValidationException;
import de.mieslinger.myknxreader.log.Kv;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tuwien.auto.calimero.GroupAddress;

/**
 * Reads the group address export of ETS ("CSV, 3/1 ... with header: no",
 * separator ";").
 * <p>
 * Example of the file content:
 * <pre>
 * "EG"; ; ;"1/-/-";"";"";"";"";"Auto"
 *  ;"Licht"; ;"1/0/-";"";"";"";"";"Auto"
 *  ; ;"Flur oben - Schalten";"1/0/9";"";"";"Flur Licht Treppe";"DPST-1-1";"Auto"
 * </pre>
 * Columns: 0 main group, 1 middle group, 2 name, 3 address, 6 description, 7
 * datapoint type. The address column tells the type of the line: "1/-/-" is a
 * main group, "1/0/-" is a middle group, "1/0/9" is a group address.
 */
public final class GroupAddressFile {

    private static final Logger logger = LoggerFactory.getLogger(GroupAddressFile.class);
    private static final Pattern MAIN = Pattern.compile("(\\d+)/-/-");
    private static final Pattern MIDDLE = Pattern.compile("(\\d+)/(\\d+)/-");
    private static final Pattern GA = Pattern.compile("(\\d+)/(\\d+)/(\\d+)");

    private GroupAddressFile() {
    }

    /**
     * Reads a file.
     *
     * @param file the ETS export
     * @param charset the character set of the file. ETS uses ISO-8859-1.
     * @return the catalog
     * @throws IOException if the file is not readable
     */
    public static GaCatalog load(Path file, Charset charset) throws IOException {
        try (Reader r = new InputStreamReader(Files.newInputStream(file), charset)) {
            return parse(r);
        }
    }

    /**
     * Reads the content of an ETS export.
     *
     * @param reader the content
     * @return the catalog
     * @throws IOException if the content is not readable
     */
    public static GaCatalog parse(Reader reader) throws IOException {
        CSVParser parser = new CSVParserBuilder()
                .withSeparator(';')
                .withIgnoreQuotations(false)
                .build();
        Builder b = new Builder();
        try (CSVReader csv = new CSVReaderBuilder(reader).withCSVParser(parser).build()) {
            String[] line;
            int lineNo = 0;
            while ((line = csv.readNext()) != null) {
                lineNo++;
                b.add(lineNo, line);
            }
        } catch (CsvValidationException e) {
            throw new IOException("The group address file has a CSV error: " + e.getMessage(), e);
        }
        return b.build();
    }

    private static String col(String[] line, int i) {
        return i < line.length && line[i] != null ? line[i].trim() : "";
    }

    /**
     * Collects the lines and keeps the structure of main groups and middle
     * groups.
     */
    private static final class Builder {

        private final List<GaEntry> entries = new ArrayList<>();
        private final Map<Integer, String> mainNames = new LinkedHashMap<>();
        private final Map<Integer, Map<Integer, String>> middleNames = new LinkedHashMap<>();
        private final Map<Integer, Map<Integer, List<GaEntry>>> tree = new LinkedHashMap<>();
        private final Map<GroupAddress, Integer> seen = new LinkedHashMap<>();

        void add(int lineNo, String[] line) {
            String address = col(line, 3);
            Matcher m;
            if ((m = MAIN.matcher(address)).matches()) {
                int main = Integer.parseInt(m.group(1));
                mainNames.put(main, col(line, 0));
                tree.computeIfAbsent(main, k -> new LinkedHashMap<>());
            } else if ((m = MIDDLE.matcher(address)).matches()) {
                int main = Integer.parseInt(m.group(1));
                int middle = Integer.parseInt(m.group(2));
                middleNames.computeIfAbsent(main, k -> new LinkedHashMap<>()).put(middle, col(line, 1));
                tree.computeIfAbsent(main, k -> new LinkedHashMap<>()).computeIfAbsent(middle, k -> new ArrayList<>());
            } else if ((m = GA.matcher(address)).matches()) {
                addGroupAddress(lineNo, line, m);
            } else if (!address.isEmpty() || line.length > 1) {
                logger.warn(Kv.msg("The group address file has a line with an unknown format. The service ignores this line.",
                        "line", lineNo, "address", address));
            }
        }

        private void addGroupAddress(int lineNo, String[] line, Matcher m) {
            int main = Integer.parseInt(m.group(1));
            int middle = Integer.parseInt(m.group(2));
            int sub = Integer.parseInt(m.group(3));
            if (main > 31 || middle > 7 || sub > 255) {
                logger.warn(Kv.msg("The group address is out of range. The service ignores this line.",
                        "line", lineNo, "address", m.group()));
                return;
            }
            GroupAddress ga = new GroupAddress(main, middle, sub);
            Integer first = seen.putIfAbsent(ga, lineNo);
            if (first != null) {
                logger.warn(Kv.msg("The group address file contains this address two times. The service uses the first line.",
                        "address", ga, "line", lineNo, "first_line", first));
                return;
            }
            String dpst = col(line, 7);
            DptIds.Parsed dpt = DptIds.fromEts(dpst);
            if (dpt == null && !dpst.isEmpty()) {
                logger.warn(Kv.msg("The datapoint type has an unknown format. The service uses the address without a datapoint type.",
                        "address", ga, "dpt", dpst));
            }
            GaEntry e = new GaEntry(ga,
                    mainNames.getOrDefault(main, ""),
                    middleNames.getOrDefault(main, Map.of()).getOrDefault(middle, ""),
                    col(line, 2),
                    col(line, 6),
                    dpst,
                    dpt == null ? null : dpt.id(),
                    dpt != null && dpt.subtypeKnown());
            entries.add(e);
            tree.computeIfAbsent(main, k -> new LinkedHashMap<>()).computeIfAbsent(middle, k -> new ArrayList<>()).add(e);
        }

        GaCatalog build() {
            List<GaCatalog.MainGroup> mains = new ArrayList<>();
            for (Map.Entry<Integer, Map<Integer, List<GaEntry>>> me : tree.entrySet()) {
                int main = me.getKey();
                List<GaCatalog.MiddleGroup> middles = new ArrayList<>();
                for (Map.Entry<Integer, List<GaEntry>> mi : me.getValue().entrySet()) {
                    middles.add(new GaCatalog.MiddleGroup(main, mi.getKey(),
                            middleNames.getOrDefault(main, Map.of()).getOrDefault(mi.getKey(), ""),
                            List.copyOf(mi.getValue())));
                }
                mains.add(new GaCatalog.MainGroup(main, mainNames.getOrDefault(main, ""), List.copyOf(middles)));
            }
            return new GaCatalog(entries, mains);
        }
    }
}
