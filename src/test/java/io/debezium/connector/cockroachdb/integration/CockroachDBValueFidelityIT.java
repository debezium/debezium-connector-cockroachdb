/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb.integration;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Values that have to arrive as they are in the table: JSONB strings with their quotes
 * (debezium/dbz#3248), a BYTES column with a default under every {@code binary.handling.mode}
 * (debezium/dbz#3249), a DECIMAL of more than 1,000 digits (debezium/dbz#3250), the default of
 * a TIMESTAMPTZ column in UTC (debezium/dbz#3252), temporal values at the edges of their types
 * (debezium/dbz#3253), the defaults of the columns as the values that the events carry
 * (debezium/dbz#3257), and an integer column with a sequence default as an integer (debezium/dbz#3258).
 *
 * @author Virag Tripathi
 */
public class CockroachDBValueFidelityIT extends AbstractCockroachDBPipelineIT {

    private Connection connection;

    @AfterEach
    public void closeConnection() throws Exception {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
        connection = null;
    }

    @Test
    public void shouldEmitJsonbStringsWithTheirQuotes() throws Exception {
        connection = openDatabase("jsonb_text_testdb");
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TABLE IF NOT EXISTS docs (id INT8 PRIMARY KEY, doc JSONB)");
            stmt.execute("UPSERT INTO docs VALUES "
                    + "(1, '\"abc\"'), "
                    + "(2, '{\"a\": 1}'), "
                    + "(3, '1.50'), "
                    + "(4, 'true'), "
                    + "(5, '[1, \"x\"]'), "
                    + "(6, '\"{\\\"role\\\":\\\"admin\\\"}\"'), "
                    + "(7, '\"\"'), "
                    + "(8, NULL)");
        }

        startTask(baseConnectorConfig("jsonb-text-test", "jsonb_text_testdb", "public.docs"));

        Map<Long, String> docs = new HashMap<>();
        for (SourceRecord record : pollForRecords(8, 45)) {
            Struct after = ((Struct) record.value()).getStruct("after");
            docs.put(after.getInt64("id"), after.getString("doc"));
        }
        assertThat(docs).as("Should receive the eight seed rows").hasSize(8);

        // A JSONB string is emitted as JSON text, like every other JSONB value.
        assertThat(docs.get(1L)).isEqualTo("\"abc\"");
        assertThat(docs.get(7L)).isEqualTo("\"\"");
        assertThat(docs.get(3L)).isEqualTo("1.50");
        assertThat(docs.get(4L)).isEqualTo("true");
        assertThat(docs.get(8L)).isNull();

        ObjectMapper mapper = new ObjectMapper();
        assertThat(mapper.readTree(docs.get(2L))).isEqualTo(mapper.readTree("{\"a\": 1}"));
        assertThat(mapper.readTree(docs.get(5L))).isEqualTo(mapper.readTree("[1, \"x\"]"));

        // A string whose text is JSON stays a string for a consumer that parses the field.
        JsonNode stringWithJsonText = mapper.readTree(docs.get(6L));
        assertThat(stringWithJsonText.isTextual()).isTrue();
        assertThat(stringWithJsonText.asText()).isEqualTo("{\"role\":\"admin\"}");
    }

    @Test
    public void shouldStartWithBytesDefaultAndBase64BinaryHandling() throws Exception {
        connection = openDatabase("bytes_default_b64_testdb");
        createTableWithBytesDefaults();

        Map<String, String> config = baseConnectorConfig("bytes-default-b64-test", "bytes_default_b64_testdb", "public.files");
        config.put("binary.handling.mode", "base64");
        startTask(config);

        List<SourceRecord> records = pollForRecords(1, 45);
        assertThat(records).as("Should receive the seed row").isNotEmpty();
        Struct after = ((Struct) records.get(0).value()).getStruct("after");
        Schema afterSchema = after.schema();

        assertThat(afterSchema.field("b").schema().type()).isEqualTo(Schema.Type.STRING);
        assertThat(afterSchema.field("b").schema().defaultValue()).isEqualTo("AQL/");
        assertThat(afterSchema.field("x").schema().defaultValue()).isEqualTo("AQI=");
        assertThat(afterSchema.field("t").schema().defaultValue()).isEqualTo("YWJj");
        assertThat(afterSchema.field("e").schema().defaultValue()).isEqualTo("");
        assertThat(after.getString("b")).isEqualTo("AQL/");
        assertThat(after.getString("s")).isEqualTo("x");
        assertSerializesWithSchemas(records.get(0));
    }

    @Test
    public void shouldEmitBytesDefaultAsTheBytesOfTheDefault() throws Exception {
        connection = openDatabase("bytes_default_testdb");
        createTableWithBytesDefaults();

        startTask(baseConnectorConfig("bytes-default-test", "bytes_default_testdb", "public.files"));

        List<SourceRecord> records = pollForRecords(1, 45);
        assertThat(records).as("Should receive the seed row").isNotEmpty();
        Struct after = ((Struct) records.get(0).value()).getStruct("after");
        Schema afterSchema = after.schema();

        assertThat(afterSchema.field("b").schema().type()).isEqualTo(Schema.Type.BYTES);
        assertThat(bytes(afterSchema.field("b").schema().defaultValue())).containsExactly(0x01, 0x02, 0xff);
        assertThat(bytes(afterSchema.field("x").schema().defaultValue())).containsExactly(0x01, 0x02);
        assertThat(bytes(afterSchema.field("t").schema().defaultValue())).containsExactly('a', 'b', 'c');
        assertThat(bytes(afterSchema.field("e").schema().defaultValue())).isEmpty();
        assertThat(bytes(after.get("b"))).containsExactly(0x01, 0x02, 0xff);
        assertSerializesWithSchemas(records.get(0));
    }

    @Test
    public void shouldEmitDecimalOfMoreThanAThousandDigits() throws Exception {
        connection = openDatabase("long_decimal_testdb");
        String digits = "1" + "0".repeat(1200);
        String fraction = "0." + "0".repeat(1499) + "1";
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TABLE IF NOT EXISTS amounts (id INT8 PRIMARY KEY, dec DECIMAL)");
            stmt.execute("UPSERT INTO amounts VALUES (1, 12.5), (2, '" + digits + "'), (3, '" + fraction + "')");
        }

        startTask(baseConnectorConfig("long-decimal-test", "long_decimal_testdb", "public.amounts"));

        Map<Long, String> amounts = new HashMap<>();
        List<SourceRecord> records = pollForRecords(3, 45);
        for (SourceRecord record : records) {
            Struct after = ((Struct) record.value()).getStruct("after");
            amounts.put(after.getInt64("id"), after.getString("dec"));
        }
        assertThat(amounts).as("Should receive the three seed rows").hasSize(3);
        assertThat(amounts.get(1L)).isEqualTo("12.5");
        assertThat(amounts.get(2L)).isEqualTo(digits);
        assertThat(amounts.get(3L)).isEqualTo(fraction);
        assertSerializesWithSchemas(records.get(1));
    }

    /**
     * CockroachDB writes the default of a TIMESTAMPTZ column in the time zone of the session, and the session
     * of the connector has the time zone of the JVM (debezium/dbz#3252). The schema of the record
     * has the default in UTC, like the values of the events, whatever that time zone is.
     */
    @Test
    public void shouldWriteTheDefaultOfATimestamptzColumnInUtc() throws Exception {
        TimeZone timeZoneOfTheJvm = TimeZone.getDefault();
        // A time zone that is not UTC at any time, and whose offset had seconds in the year 1800.
        TimeZone.setDefault(TimeZone.getTimeZone("Asia/Kolkata"));
        try {
            connection = openDatabase("tstz_default_testdb");
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE IF NOT EXISTS events (id INT8 PRIMARY KEY, "
                        + "created TIMESTAMPTZ DEFAULT '2026-07-01 10:00:00.123456+00', founded TIMESTAMPTZ DEFAULT '1800-01-01 12:00:00+00')");
                stmt.execute("UPSERT INTO events (id) VALUES (1)");
            }

            startTask(baseConnectorConfig("tstz-default-test", "tstz_default_testdb", "public.events"));

            List<SourceRecord> records = pollForRecords(1, 45);
            assertThat(records).as("Should receive the seed row").hasSize(1);
            Struct after = ((Struct) records.get(0).value()).getStruct("after");
            assertThat(after.schema().field("created").schema().defaultValue()).isEqualTo("2026-07-01T10:00:00.123456Z");
            assertThat(after.schema().field("founded").schema().defaultValue()).isEqualTo("1800-01-01T12:00:00Z");
            // The row has the defaults as its values, and an event has a TIMESTAMPTZ in UTC.
            assertThat(after.getString("created")).isEqualTo("2026-07-01T10:00:00.123456Z");
            assertThat(after.getString("founded")).isEqualTo("1800-01-01T12:00:00Z");
            assertSerializesWithSchemas(records.get(0));
        }
        finally {
            TimeZone.setDefault(timeZoneOfTheJvm);
        }
    }

    /**
     * CockroachDB writes the default of a column as a constant of SQL (debezium/dbz#3257): a string
     * with a quote, a backslash or a character that is not printable ASCII as an escape string, a bit string as
     * {@code B'1010'}, a collated string with its collation, the default of an enum column with the name of its
     * type, a DECIMAL without the scale of its column, and an infinite FLOAT as {@code +Inf}. The schema of the
     * record has each default as the value that an event of the column carries. The row shows that value: it
     * takes every default. An infinite FLOAT has no default in the schema: the Debezium JDBC sink fails when
     * it writes such a default into the definition of a column.
     */
    @Test
    public void shouldWriteDefaultsAsTheValuesOfTheEvents() throws Exception {
        connection = openDatabase("value_defaults_testdb");
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TYPE IF NOT EXISTS mood AS ENUM ('ok', 'it''s')");
            stmt.execute("CREATE TABLE IF NOT EXISTS settings (id INT8 PRIMARY KEY, "
                    + "s_plain STRING DEFAULT 'plain', "
                    + "s_accent STRING DEFAULT 'caf\u00e9', "
                    + "s_quote STRING DEFAULT 'it''s', "
                    + "s_backslash STRING DEFAULT 'back\\slash', "
                    + "s_tab STRING DEFAULT e'tab\\there', "
                    + "s_emoji STRING DEFAULT '\ud83d\ude00', "
                    + "v VARCHAR(20) DEFAULT 'Zo\u00eb', "
                    + "c CHAR(5) DEFAULT 'ab', "
                    + "coll STRING COLLATE en DEFAULT ('x' COLLATE en), "
                    + "en mood DEFAULT 'ok', "
                    + "en_quote mood DEFAULT 'it''s', "
                    + "b BIT(4) DEFAULT B'1010', "
                    + "vb VARBIT DEFAULT B'101', "
                    + "d DECIMAL(10,2) DEFAULT 1.5, "
                    + "d_whole DECIMAL(10,2) DEFAULT 100, "
                    + "d_round DECIMAL(10,2) DEFAULT 1.555, "
                    + "d_nan DECIMAL DEFAULT 'NaN', "
                    + "d_inf DECIMAL DEFAULT 'Infinity', "
                    + "d_ninf DECIMAL DEFAULT '-Infinity', "
                    + "f_inf FLOAT8 DEFAULT 'Infinity', "
                    + "f_ninf FLOAT8 DEFAULT '-Infinity', "
                    + "f_nan FLOAT8 DEFAULT 'NaN', "
                    + "r_inf FLOAT4 DEFAULT 'Infinity', "
                    + "j JSONB DEFAULT '{\"name\": \"Zo\u00eb\", \"q\": \"it''s\"}', "
                    + "g GEOGRAPHY DEFAULT 'POINT(-74 40.7)')");
            stmt.execute("UPSERT INTO settings (id) VALUES (1)");
        }

        startTask(baseConnectorConfig("value-defaults-test", "value_defaults_testdb", "public.settings"));

        List<SourceRecord> records = pollForRecords(1, 45);
        assertThat(records).as("Should receive the seed row").isNotEmpty();
        Struct after = ((Struct) records.get(0).value()).getStruct("after");
        Schema schema = after.schema();

        Map<String, Object> defaults = new LinkedHashMap<>();
        defaults.put("s_plain", "plain");
        defaults.put("s_accent", "caf\u00e9");
        defaults.put("s_quote", "it's");
        defaults.put("s_backslash", "back\\slash");
        defaults.put("s_tab", "tab\there");
        defaults.put("s_emoji", "\ud83d\ude00");
        defaults.put("v", "Zo\u00eb");
        // CockroachDB does not pad the CHAR(5) value of an event.
        defaults.put("c", "ab");
        defaults.put("coll", "x");
        defaults.put("en", "ok");
        defaults.put("en_quote", "it's");
        defaults.put("b", "1010");
        defaults.put("vb", "101");
        defaults.put("d", "1.50");
        defaults.put("d_whole", "100.00");
        // CockroachDB rounds the default to the scale of the column when it stores it.
        defaults.put("d_round", "1.56");
        defaults.put("d_nan", "NaN");
        defaults.put("d_inf", "Infinity");
        defaults.put("d_ninf", "-Infinity");
        for (Map.Entry<String, Object> column : defaults.entrySet()) {
            assertThat(after.get(column.getKey())).as("Value of %s", column.getKey()).isEqualTo(column.getValue());
            assertThat(schema.field(column.getKey()).schema().defaultValue()).as("Default of %s", column.getKey()).isEqualTo(column.getValue());
        }

        // The row has the defaults that are infinite or NaN, and the schema has none for them.
        Map<String, Object> infinite = new LinkedHashMap<>();
        infinite.put("f_inf", Double.POSITIVE_INFINITY);
        infinite.put("f_ninf", Double.NEGATIVE_INFINITY);
        infinite.put("f_nan", Double.NaN);
        infinite.put("r_inf", Float.POSITIVE_INFINITY);
        for (Map.Entry<String, Object> column : infinite.entrySet()) {
            assertThat(after.get(column.getKey())).as("Value of %s", column.getKey()).isEqualTo(column.getValue());
            assertThat(schema.field(column.getKey()).schema().defaultValue()).as("Default of %s", column.getKey()).isNull();
        }

        // The default of a JSONB column is the JSON of the value. CockroachDB writes it with other white space
        // than the value of an event has.
        ObjectMapper mapper = new ObjectMapper();
        JsonNode json = mapper.readTree(after.getString("j"));
        assertThat(json.get("name").asText()).isEqualTo("Zo\u00eb");
        assertThat(json.get("q").asText()).isEqualTo("it's");
        assertThat(schema.field("j").schema().defaultValue()).isInstanceOf(String.class);
        assertThat(mapper.readTree((String) schema.field("j").schema().defaultValue())).isEqualTo(json);

        // CockroachDB writes the default of a spatial column as EWKB in hex, and an event carries GeoJSON:
        // the column has no default in the schema.
        assertThat(schema.field("g").schema().defaultValue()).isNull();
        assertThat(mapper.readTree(after.getString("g")).get("type").asText()).isEqualTo("Point");
        assertSerializesWithSchemas(records.get(0));
    }

    /**
     * The JDBC driver reports an integer column whose default takes its value from a sequence under the name of
     * a serial type (debezium/dbz#3258): a column with {@code DEFAULT nextval(...)} and an identity column. Such
     * a column has the schema and the values of its integer type, also in the key of the record.
     */
    @Test
    public void shouldEmitAColumnWithASequenceDefaultAsItsIntegerType() throws Exception {
        connection = openDatabase("sequence_columns_testdb");
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE SEQUENCE IF NOT EXISTS ticket_seq");
            stmt.execute("CREATE TABLE IF NOT EXISTS tickets (id INT8 PRIMARY KEY DEFAULT nextval('ticket_seq'), "
                    + "medium INT4 NOT NULL DEFAULT nextval('ticket_seq'), "
                    + "small INT2 DEFAULT nextval('ticket_seq'), "
                    + "ident INT8 GENERATED BY DEFAULT AS IDENTITY, "
                    + "ident_always INT8 GENERATED ALWAYS AS IDENTITY, "
                    + "note STRING)");
            stmt.execute("INSERT INTO tickets (note) VALUES ('scan')");
        }

        startTask(baseConnectorConfig("sequence-columns-test", "sequence_columns_testdb", "public.tickets"));

        List<SourceRecord> scanned = pollForRecords(record -> hasNote(record, "scan"), 1, 45);
        assertThat(scanned).as("Should receive the seed row").isNotEmpty();
        assertSequenceColumns(scanned.get(0));

        // A row that is written after the start arrives the same way.
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("INSERT INTO tickets (note) VALUES ('stream')");
        }
        List<SourceRecord> streamed = pollForRecords(record -> hasNote(record, "stream"), 1, 45);
        assertThat(streamed).as("Should receive the row that was inserted after the start").isNotEmpty();
        assertSequenceColumns(streamed.get(0));
    }

    private static boolean hasNote(SourceRecord record, String note) {
        return record.value() instanceof Struct value && value.schema().field("after") != null && value.getStruct("after") != null
                && note.equals(value.getStruct("after").getString("note"));
    }

    private static void assertSequenceColumns(SourceRecord record) {
        Struct key = (Struct) record.key();
        Struct after = ((Struct) record.value()).getStruct("after");
        assertThat(key.schema().field("id").schema().type()).as("Type of the key column").isEqualTo(Schema.Type.INT64);
        assertThat(key.get("id")).isInstanceOf(Long.class).isEqualTo(after.get("id"));
        Map<String, Schema.Type> types = new LinkedHashMap<>();
        types.put("id", Schema.Type.INT64);
        types.put("medium", Schema.Type.INT32);
        types.put("small", Schema.Type.INT16);
        types.put("ident", Schema.Type.INT64);
        types.put("ident_always", Schema.Type.INT64);
        for (Map.Entry<String, Schema.Type> column : types.entrySet()) {
            assertThat(after.schema().field(column.getKey()).schema().type()).as("Type of %s", column.getKey()).isEqualTo(column.getValue());
            assertThat(after.get(column.getKey())).as("Value of %s", column.getKey()).isInstanceOf(Number.class);
        }
        assertSerializesWithSchemas(record);
    }

    /**
     * Infinity, a year before the common era, a year of more than four digits and the end of the day
     * (debezium/dbz#3253). CockroachDB writes them in forms that the ISO formats do not read, and
     * the fields of the Debezium time types have no infinity, for which the connector emits the values of
     * the PostgreSQL connector. An infinite DATE stays null: the Debezium JDBC sink fails at that value.
     */
    @Test
    public void shouldEmitTemporalValuesAtTheEdges() throws Exception {
        connection = openDatabase("temporal_edges_testdb");
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TABLE IF NOT EXISTS edges (id INT8 PRIMARY KEY, d DATE, ts TIMESTAMP, tstz TIMESTAMPTZ, t TIME, ttz TIMETZ, "
                    + "d_inf DATE DEFAULT 'infinity', ts_ninf TIMESTAMP DEFAULT '-infinity', tstz_inf TIMESTAMPTZ DEFAULT 'infinity', "
                    + "ts_bc TIMESTAMP DEFAULT '0044-03-15 12:00:00 BC', tstz_far TIMESTAMPTZ DEFAULT '10000-01-01 00:00:00+00', "
                    + "t_end TIME DEFAULT '24:00:00')");
            stmt.execute("UPSERT INTO edges (id, d, ts, tstz, t, ttz) VALUES "
                    + "(1, 'infinity', 'infinity', 'infinity', '24:00:00', '24:00:00+00'), "
                    + "(2, '-infinity', '-infinity', '-infinity', '00:00:00', '00:00:00-15:59'), "
                    + "(3, '0044-03-15 BC', '0044-03-15 12:00:00 BC', '0044-03-15 12:00:00+00 BC', '23:59:59.999999', '24:00:00-15:59'), "
                    + "(4, '10000-01-01', '10000-01-01 00:00:00', '10000-01-01 00:00:00+00', '12:00:00', '12:00:00+05:30'), "
                    // The latest values: a DATE, a TIMESTAMP that the microseconds of the field can hold, a TIMESTAMPTZ.
                    + "(5, '5874897-12-31', '294247-01-10 04:00:54.775806', '294276-12-31 23:59:59.999999+00', '12:00:00', '12:00:00+00'), "
                    // The earliest values.
                    + "(6, '4714-11-24 BC', '4714-11-24 00:00:00 BC', '4714-11-24 00:00:00+00 BC', '00:00:00.000001', '12:00:00-08')");
        }

        startTask(baseConnectorConfig("temporal-edges-test", "temporal_edges_testdb", "public.edges"));

        Map<Long, Struct> rows = new HashMap<>();
        List<SourceRecord> records = pollForRecords(6, 45);
        for (SourceRecord record : records) {
            Struct after = ((Struct) record.value()).getStruct("after");
            rows.put(after.getInt64("id"), after);
            assertSerializesWithSchemas(record);
        }
        assertThat(rows).as("Should receive the six seed rows").hasSize(6);

        // An infinite DATE stays null: the Debezium JDBC sink fails at the value of the PostgreSQL connector.
        assertTemporalValues(rows.get(1L), null, Long.MAX_VALUE, "infinity", 86_400_000_000L, "24:00:00Z");
        assertTemporalValues(rows.get(2L), -2147472691, Long.MIN_VALUE, "-infinity", 0L, "00:00:00-15:59");
        // The end of the day at an offset other than UTC is the same time of the day in a form that the type has.
        assertTemporalValues(rows.get(3L), (int) LocalDate.of(-43, 3, 15).toEpochDay(), -63517780800000000L, "-0043-03-15T12:00:00Z",
                86_399_999_999L, "00:00:00-15:59");
        assertTemporalValues(rows.get(4L), (int) LocalDate.of(10000, 1, 1).toEpochDay(), 253402300800000000L, "+10000-01-01T00:00:00Z",
                43_200_000_000L, "12:00:00+05:30");
        assertTemporalValues(rows.get(5L), (int) LocalDate.of(5874897, 12, 31).toEpochDay(), Long.MAX_VALUE - 1, "+294276-12-31T23:59:59.999999Z",
                43_200_000_000L, "12:00:00Z");
        assertTemporalValues(rows.get(6L), (int) LocalDate.of(-4713, 11, 24).toEpochDay(),
                LocalDateTime.of(-4713, 11, 24, 0, 0).toEpochSecond(ZoneOffset.UTC) * 1_000_000L, "-4713-11-24T00:00:00Z", 1L, "12:00:00-08:00");

        // The defaults of the columns, in the schema and as the values of the rows.
        Struct row = rows.get(1L);
        Schema schema = row.schema();
        // The schema has no default that the Debezium JDBC sink cannot write into the definition of a column:
        // an infinite DATE or TIMESTAMP, and a year of more than four digits.
        assertThat(schema.field("d_inf").schema().defaultValue()).isNull();
        assertThat(schema.field("ts_ninf").schema().defaultValue()).isNull();
        assertThat(schema.field("tstz_inf").schema().defaultValue()).isEqualTo("infinity");
        assertThat(schema.field("ts_bc").schema().defaultValue()).isEqualTo(-63517780800000000L);
        assertThat(schema.field("tstz_far").schema().defaultValue()).isNull();
        assertThat(schema.field("t_end").schema().defaultValue()).isEqualTo(86_400_000_000L);
        assertThat(row.getInt32("d_inf")).isNull();
        assertThat(row.getInt64("ts_ninf")).isEqualTo(Long.MIN_VALUE);
        assertThat(row.getString("tstz_inf")).isEqualTo("infinity");
        assertThat(row.getInt64("ts_bc")).isEqualTo(-63517780800000000L);
        assertThat(row.getString("tstz_far")).isEqualTo("+10000-01-01T00:00:00Z");
        assertThat(row.getInt64("t_end")).isEqualTo(86_400_000_000L);
    }

    private static void assertTemporalValues(Struct row, Integer date, long timestamp, String zonedTimestamp, long time, String zonedTime) {
        assertThat(row).as("Should receive the row").isNotNull();
        String id = "row " + row.getInt64("id");
        assertThat(row.getInt32("d")).as("DATE of %s", id).isEqualTo(date);
        assertThat(row.getInt64("ts")).as("TIMESTAMP of %s", id).isEqualTo(timestamp);
        assertThat(row.getString("tstz")).as("TIMESTAMPTZ of %s", id).isEqualTo(zonedTimestamp);
        assertThat(row.getInt64("t")).as("TIME of %s", id).isEqualTo(time);
        assertThat(row.getString("ttz")).as("TIMETZ of %s", id).isEqualTo(zonedTime);
    }

    private void createTableWithBytesDefaults() throws Exception {
        try (Statement stmt = connection.createStatement()) {
            // Four ways to write the default of a BYTES column, and a column of another type with a default.
            stmt.execute("CREATE TABLE IF NOT EXISTS files (id INT8 PRIMARY KEY, "
                    + "b BYTES DEFAULT b'\\x01\\x02\\xff', "
                    + "x BYTES DEFAULT x'0102', "
                    + "t BYTES DEFAULT 'abc'::BYTES, "
                    + "e BYTES DEFAULT b'', "
                    + "s STRING DEFAULT 'x')");
            stmt.execute("UPSERT INTO files (id) VALUES (1)");
        }
    }

    private static byte[] bytes(Object value) {
        assertThat(value).isNotNull();
        return value instanceof ByteBuffer ? ((ByteBuffer) value).array() : (byte[]) value;
    }

    private static void assertSerializesWithSchemas(SourceRecord record) {
        try (JsonConverter jsonConverter = new JsonConverter()) {
            Map<String, Object> converterConfig = new HashMap<>();
            converterConfig.put("schemas.enable", "true");
            converterConfig.put("converter.type", "value");
            jsonConverter.configure(converterConfig);
            assertThat(jsonConverter.fromConnectData(record.topic(), record.valueSchema(), record.value())).isNotEmpty();
        }
    }
}
