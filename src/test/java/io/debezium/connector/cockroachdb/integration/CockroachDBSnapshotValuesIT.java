/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb.integration;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.connector.cockroachdb.CockroachDBSignalBasedIncrementalSnapshotChangeEventSource;
import io.debezium.junit.logging.LogInterceptor;

/**
 * The rows of an incremental snapshot (debezium/dbz#3243). The connector reads them with a query,
 * and it reads the events of the same rows from a changefeed. Both have to give the same record, and the
 * snapshot has to read every row, whatever the type of the key that bounds its chunks, and also when it
 * loses its connection (debezium/dbz#3254) and when the table gets other columns
 * (debezium/dbz#3259).
 *
 * @author Virag Tripathi
 */
public class CockroachDBSnapshotValuesIT extends AbstractCockroachDBPipelineIT {

    /** The value that the tests of a column change give row 6 while the snapshot runs. */
    private static final String CHANGED_VALUE = "a6 updated";

    private Connection connection;
    private TimeZone timeZoneOfTheJvm;
    /** The log of the incremental snapshot of the connector, of the last snapshot during which statements ran. */
    private LogInterceptor snapshotLogs;

    /**
     * The JDBC driver opens a session in the time zone of the JVM, and builds a {@code java.sql.Timestamp} in
     * it. A zone with daylight saving time shows whether a row or a chunk depends on either.
     */
    @BeforeEach
    public void runInATimeZoneWithDaylightSavingTime() {
        timeZoneOfTheJvm = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
    }

    @AfterEach
    public void restoreTimeZoneAndCloseConnection() throws Exception {
        TimeZone.setDefault(timeZoneOfTheJvm);
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
        connection = null;
    }

    @Test
    public void shouldEmitARowOfAnIncrementalSnapshotAsTheEventOfTheSameRow() throws Exception {
        String database = "snapshot_values_testdb";
        connection = openDatabase(database);
        sql("CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')");
        sql("CREATE TABLE v_signal (id STRING PRIMARY KEY, type STRING NOT NULL, data STRING)");
        sql("CREATE TABLE v_types (id INT8 PRIMARY KEY, c_bool BOOL, c_int2 INT2, c_int4 INT4, c_int8 INT8, c_f4 FLOAT4, c_f8 FLOAT8, "
                + "c_dec DECIMAL(30,18), c_dec2 DECIMAL(10,2), c_decu DECIMAL, c_str STRING, c_char CHAR(3), c_varchar VARCHAR(10), c_bytes BYTES, "
                + "c_bit BIT(4), c_varbit VARBIT, c_date DATE, c_time TIME, c_time3 TIME(3), c_timetz TIMETZ, c_ts TIMESTAMP, c_ts0 TIMESTAMP(0), "
                + "c_tstz TIMESTAMPTZ, c_interval INTERVAL, c_inet INET, c_uuid UUID, c_jsonb JSONB, c_int_arr INT8[], c_str_arr STRING[], "
                + "c_dec_arr DECIMAL[], c_ts_arr TIMESTAMP[], c_tstz_arr TIMESTAMPTZ[], c_bytes_arr BYTES[], c_vector VECTOR(3), c_geog GEOGRAPHY, "
                + "c_geom GEOMETRY, c_enum mood, c_name NAME)");
        sql("INSERT INTO v_types VALUES (1, true, 7, 70000, 7000000000, 1.5, 2.25, 12.345678901234567890, 1.5, 0.0000001, 'hello', 'abc', 'v', "
                + "x'01ff', B'1010', B'011', '2026-06-08', '11:01:45.883123', '11:01:45.883', '11:01:45.883123+02', '2026-06-08 11:01:45.883123', "
                + "'2026-06-08 11:01:45', '2026-06-08 09:01:45.883123+00', INTERVAL '1 year 2 mons 3 days 04:05:06.789', '192.168.1.10/24', "
                + "'f47ac10b-58cc-4372-a567-0e02b2c3d479', '{\"a\": [1, 2], \"s\": \"x\"}', ARRAY[1,2,3], ARRAY['x','y z','q\"t'], ARRAY[1.25,2.50], "
                + "ARRAY['2026-06-08 11:01:45.883'::TIMESTAMP], ARRAY['2026-06-08 09:01:45.883+00'::TIMESTAMPTZ], ARRAY[x'01ff'::BYTES], "
                + "'[1.5,2.5,3.5]', 'POINT(-74 40.7)', 'LINESTRING(0 0, 1 1)', 'happy', 'nm')");
        sql("INSERT INTO v_types (id, c_dec, c_decu, c_f4, c_f8, c_jsonb, c_str) VALUES "
                + "(2, 0.000000000000000001, 123456789012345678901234567890.5, 'NaN', 'Infinity', '\"abc\"', '')");
        sql("INSERT INTO v_types (id, c_date, c_ts, c_tstz) VALUES (3, 'infinity', 'infinity', 'infinity')");
        sql("INSERT INTO v_types (id, c_date, c_ts, c_tstz) VALUES (4, '-infinity', '-infinity', '-infinity')");
        sql("INSERT INTO v_types (id, c_date, c_ts, c_tstz) VALUES (5, '10000-01-01', '10000-01-01 00:00:00', '10000-01-01 00:00:00+00')");
        sql("INSERT INTO v_types (id, c_date, c_ts, c_tstz) VALUES (6, '0044-03-15 BC', '0044-03-15 12:00:00 BC', '0044-03-15 12:00:00+00 BC')");
        sql("INSERT INTO v_types (id, c_time, c_timetz) VALUES (7, '24:00:00', '24:00:00+00')");
        sql("INSERT INTO v_types (id, c_decu, c_f8, c_dec2) VALUES (8, 'NaN', '-Infinity', 100)");
        sql("INSERT INTO v_types (id, c_decu, c_ts, c_tstz) VALUES (9, 1E+30, '2026-03-08 02:30:00', '2026-03-08 02:30:00-05')");
        sql("INSERT INTO v_types (id) VALUES (10)");
        // A condition of the snapshot is part of the chunk query, which runs in a session in UTC.
        sql("CREATE TABLE v_events (id INT8 PRIMARY KEY, at TIMESTAMPTZ NOT NULL)");
        sql("INSERT INTO v_events VALUES (1, '2026-06-08 08:30:00+00'), (2, '2026-06-08 09:30:00+00'), (3, '2026-06-08 12:59:00+00'), "
                + "(4, '2026-06-08 13:30:00+00')");

        Map<String, String> config = baseConnectorConfig("snapshot-values-test", database, "public.v_signal,public.v_types,public.v_events");
        config.put("signal.data.collection", database + ".public.v_signal");
        config.put("incremental.snapshot.chunk.size", "4");
        startTask(config);

        Map<String, Map<Long, SourceRecord>> events = collect(record -> !isIncrementalSnapshotRead(record), Map.of("v_types", 10), 90);
        assertThat(events.get("v_types").keySet()).as("The initial scan of the changefeed delivers every row").hasSize(10);

        sql("INSERT INTO v_signal VALUES ('snapshot-1', 'execute-snapshot', '{\"data-collections\": [\"" + database + ".public.v_types\", \""
                + database + ".public.v_events\"], \"type\": \"incremental\", \"additional-conditions\": [{\"data-collection\": \"" + database
                + ".public.v_events\", \"filter\": \"at >= ''2026-06-08 09:00:00'' AND at < ''2026-06-08 13:00:00''\"}]}')");
        Map<String, Map<Long, SourceRecord>> snapshot = collect(CockroachDBSnapshotValuesIT::isIncrementalSnapshotRead,
                Map.of("v_types", 10, "v_events", 2), 120);
        // A row that the condition does not select would arrive with the rows that it selects.
        collect(CockroachDBSnapshotValuesIT::isIncrementalSnapshotRead, Map.of("v_events", 3), 5)
                .forEach((table, rows) -> snapshot.computeIfAbsent(table, name -> new TreeMap<>()).putAll(rows));

        assertThat(snapshot.get("v_types").keySet()).as("The incremental snapshot reads every row").isEqualTo(events.get("v_types").keySet());
        for (Map.Entry<Long, SourceRecord> row : events.get("v_types").entrySet()) {
            SourceRecord event = row.getValue();
            SourceRecord read = snapshot.get("v_types").get(row.getKey());
            assertThat(read.keySchema()).as("key schema of row %s", row.getKey()).isEqualTo(event.keySchema());
            assertThat(read.key()).as("key of row %s", row.getKey()).isEqualTo(event.key());
            assertThat(read.valueSchema().field("after").schema()).as("schema of row %s", row.getKey())
                    .isEqualTo(event.valueSchema().field("after").schema());
            Struct ofEvent = ((Struct) event.value()).getStruct("after");
            Struct ofRead = ((Struct) read.value()).getStruct("after");
            for (Field field : ofEvent.schema().fields()) {
                assertThat(ofRead.get(field)).as("%s of row %s", field.name(), row.getKey()).isEqualTo(ofEvent.get(field));
            }
        }

        // The values of the first row, so that two records that are equal are not two records without values.
        Struct first = ((Struct) snapshot.get("v_types").get(1L).value()).getStruct("after");
        assertThat(first.get("c_ts")).isEqualTo(microsOf(LocalDateTime.of(2026, 6, 8, 11, 1, 45, 883_123_000)));
        assertThat(first.get("c_ts0")).isEqualTo(microsOf(LocalDateTime.of(2026, 6, 8, 11, 1, 45)));
        assertThat(first.get("c_tstz")).isEqualTo("2026-06-08T09:01:45.883123Z");
        assertThat(first.get("c_time")).isEqualTo(39_705_883_123L);
        assertThat(first.get("c_time3")).isEqualTo(39_705_883_000L);
        assertThat(first.get("c_timetz")).isEqualTo("11:01:45.883123+02:00");
        assertThat(first.get("c_date")).isEqualTo((int) LocalDate.of(2026, 6, 8).toEpochDay());
        assertThat(first.get("c_dec")).isEqualTo("12.345678901234567890");
        assertThat(first.get("c_dec2")).isEqualTo("1.50");
        assertThat(first.get("c_decu")).isEqualTo("0.0000001");
        assertThat(first.get("c_interval")).isEqualTo("1 year 2 mons 3 days 04:05:06.789");
        assertThat(first.get("c_bytes")).isEqualTo(ByteBuffer.wrap(new byte[]{ 0x01, (byte) 0xff }));
        assertThat(first.get("c_int_arr")).isEqualTo("[1,2,3]");
        assertThat(first.get("c_str_arr")).isEqualTo("[\"x\",\"y z\",\"q\\\"t\"]");
        assertThat(first.get("c_tstz_arr")).isEqualTo("[\"2026-06-08T09:01:45.883Z\"]");
        assertThat(first.getString("c_geog")).contains("\"Point\"").contains("coordinates");
        assertThat(first.get("c_enum")).isEqualTo("happy");
        assertThat(first.get("c_uuid")).isEqualTo("f47ac10b-58cc-4372-a567-0e02b2c3d479");
        // A time that the time zone of the JVM does not have, and the same time with an offset.
        Struct ninth = ((Struct) snapshot.get("v_types").get(9L).value()).getStruct("after");
        assertThat(ninth.get("c_ts")).isEqualTo(microsOf(LocalDateTime.of(2026, 3, 8, 2, 30, 0)));
        assertThat(ninth.get("c_tstz")).isEqualTo("2026-03-08T07:30:00Z");
        assertThat(ninth.get("c_decu")).isEqualTo("1000000000000000000000000000000");

        assertThat(snapshot.get("v_events").keySet())
                .as("CockroachDB reads a time without a time zone in the condition of a snapshot as UTC")
                .containsExactly(2L, 3L);
    }

    @Test
    public void shouldReadEveryRowWhateverTheTypeOfTheKey() throws Exception {
        String database = "snapshot_keys_testdb";
        connection = openDatabase(database);
        sql("CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy', 'calm', 'tired')");
        sql("CREATE TABLE k_signal (id STRING PRIMARY KEY, type STRING NOT NULL, data STRING)");

        // The type of the key of every table, and the keys of its rows.
        Map<String, List<String>> keys = new LinkedHashMap<>();
        keys.put("INT8", List.of("1", "2", "3", "10", "-5", "9223372036854775807", "-9223372036854775808"));
        keys.put("STRING", List.of("'a'", "'B'", "''", "'it''s'", "'a b'", "e'\\u00e9'", "'{x}'"));
        keys.put("STRING COLLATE en", List.of("'a' COLLATE en", "'B' COLLATE en", "'c' COLLATE en", "'D' COLLATE en", "'e' COLLATE en"));
        keys.put("UUID", List.of("'00000000-0000-0000-0000-000000000001'", "'ffffffff-ffff-ffff-ffff-ffffffffffff'",
                "'123e4567-e89b-12d3-a456-426614174000'", "'223e4567-e89b-12d3-a456-426614174000'", "'323e4567-e89b-12d3-a456-426614174000'"));
        keys.put("DECIMAL", List.of("1", "1.10", "-5", "1E+30", "1E-7", "'NaN'", "'Infinity'"));
        // The driver returns a FLOAT4 as a float, which is not the value any more when it is bound.
        keys.put("FLOAT4", List.of("1.5", "0.1", "3.4e38", "2", "3"));
        // With the values at the edges of the temporal types (debezium/dbz#3253): infinity, a year
        // before the common era, a year of more than four digits and the end of the day.
        keys.put("DATE", List.of("'2026-06-08'", "'2026-06-09'", "'1970-01-01'", "'1969-12-31'", "'2026-03-08'", "'infinity'", "'-infinity'",
                "'0044-03-15 BC'", "'10000-01-01'"));
        // Times that the time zone of the JVM does not have: the clock goes from 02:00 to 03:00 on that day.
        keys.put("TIMESTAMP", List.of("'2026-03-08 02:30:00'", "'2026-03-08 02:45:00'", "'2026-03-08 03:15:00'", "'2026-03-08 03:40:00'",
                "'2026-03-08 04:10:00'", "'2026-06-08 11:01:45.883123'", "'2026-06-08 11:01:45.883124'", "'infinity'", "'-infinity'",
                "'0044-03-15 12:00:00 BC'", "'10000-01-01 00:00:00'"));
        keys.put("TIMESTAMPTZ", List.of("'2026-06-08 11:01:45.883123+02'", "'2026-06-08 11:01:45.883124+02'", "'2026-03-08 02:30:00+00'",
                "'2026-03-08 07:30:00+00'", "'2026-11-01 05:30:00+00'", "'2026-11-01 06:30:00+00'", "'infinity'", "'-infinity'",
                "'0044-03-15 12:00:00+00 BC'", "'10000-01-01 00:00:00+00'"));
        // The driver returns a TIME as a java.sql.Time, which has no microseconds.
        keys.put("TIME", List.of("'10:00:00.000100'", "'10:00:00.000200'", "'10:00:00.000300'", "'10:00:00.000400'", "'10:00:00.000500'",
                "'00:00:00'", "'23:59:59.999999'", "'24:00:00'"));
        keys.put("TIMETZ", List.of("'11:01:45.883123+02'", "'11:01:45.883124+02'", "'09:01:45.883123+00'", "'23:59:59-08'", "'12:00:00+05:30'",
                "'24:00:00+00'", "'00:00:00+00'", "'24:00:00-15:59'"));
        keys.put("BYTES", List.of("b'\\x00'", "b'\\x01\\x02'", "b'abc'", "b'\\xff'", "b''"));
        // The region of a REGIONAL BY ROW table is of such a type.
        keys.put("mood", List.of("'sad'", "'ok'", "'happy'", "'calm'", "'tired'"));

        Map<String, Integer> rows = new LinkedHashMap<>();
        int number = 0;
        for (Map.Entry<String, List<String>> type : keys.entrySet()) {
            String table = "k_" + (number++);
            sql("CREATE TABLE " + table + " (k " + type.getKey() + " PRIMARY KEY, id INT8 NOT NULL)");
            for (int id = 0; id < type.getValue().size(); id++) {
                sql("INSERT INTO " + table + " VALUES (" + type.getValue().get(id) + ", " + id + ")");
            }
            rows.put(table, type.getValue().size());
        }
        // Two columns, the first of an enumerated type, as in a REGIONAL BY ROW table.
        sql("CREATE TABLE k_two (k1 mood, k2 TIMESTAMP, id INT8 NOT NULL, PRIMARY KEY (k1, k2))");
        sql("INSERT INTO k_two VALUES ('sad', '2026-03-08 02:30:00', 0), ('sad', '2026-06-08 11:01:45.883123', 1), "
                + "('sad', '2026-06-08 11:01:45.883124', 2), ('ok', '2026-03-08 02:30:00', 3), ('ok', '2026-06-08 11:01:45.883123', 4), "
                + "('happy', '2026-03-08 02:30:00', 5), ('happy', '2026-06-08 11:01:45.883124', 6)");
        rows.put("k_two", 7);

        Map<String, String> config = baseConnectorConfig("snapshot-keys-test", database,
                "public.k_signal," + rows.keySet().stream().map(table -> "public." + table).collect(Collectors.joining(",")));
        config.put("signal.data.collection", database + ".public.k_signal");
        // Smaller than a table, so that the last row of a chunk bounds the next one, several times for every table.
        config.put("incremental.snapshot.chunk.size", "2");
        startTask(config);

        Map<String, Map<Long, SourceRecord>> events = collect(record -> !isIncrementalSnapshotRead(record), rows, 120);
        assertThat(rowsOf(events)).as("The initial scan of the changefeed delivers every row").isEqualTo(new TreeMap<>(rows));

        sql("INSERT INTO k_signal VALUES ('snapshot-1', 'execute-snapshot', '{\"data-collections\": ["
                + rows.keySet().stream().map(table -> "\"" + database + ".public." + table + "\"").collect(Collectors.joining(", "))
                + "], \"type\": \"incremental\"}')");
        Map<String, Map<Long, SourceRecord>> snapshot = collect(CockroachDBSnapshotValuesIT::isIncrementalSnapshotRead, rows, 420);

        number = 0;
        for (String type : keys.keySet()) {
            String table = "k_" + (number++);
            assertThat(idsOf(snapshot, table)).as("The rows that the snapshot reads from the table with a key of type %s", type)
                    .isEqualTo(idsOf(events, table));
        }
        assertThat(idsOf(snapshot, "k_two")).as("The rows that the snapshot reads from the table with a key of two columns")
                .isEqualTo(idsOf(events, "k_two"));
        // The key of a row of the snapshot is the key of its event: the connector compares the two to
        // leave out a row that an event has replaced while its chunk was read.
        for (Map.Entry<String, Map<Long, SourceRecord>> table : events.entrySet()) {
            for (Map.Entry<Long, SourceRecord> row : table.getValue().entrySet()) {
                assertThat(snapshot.get(table.getKey()).get(row.getKey()).key()).as("key of row %s of %s", row.getKey(), table.getKey())
                        .isEqualTo(row.getValue().key());
            }
        }
    }

    /**
     * CockroachDB orders NULL before every value (debezium/dbz#3245). The chunks of this snapshot
     * are bounded by a column that can be NULL, and the first chunk ends with a row that has NULL in it.
     */
    @Test
    public void shouldReadTheRowsAfterAChunkThatEndsWithNull() throws Exception {
        String database = "snapshot_null_key_testdb";
        connection = openDatabase(database);
        sql("CREATE TABLE n_signal (id STRING PRIMARY KEY, type STRING NOT NULL, data STRING)");
        sql("CREATE TABLE n_orders (id INT8 PRIMARY KEY, ref INT8 UNIQUE)");
        sql("INSERT INTO n_orders VALUES (1, NULL), (2, NULL), (3, NULL), (4, 40), (5, 50), (6, 60), (7, 70), (8, 80), (9, 90)");

        Map<String, String> config = baseConnectorConfig("snapshot-null-key-test", database, "public.n_signal,public.n_orders");
        config.put("signal.data.collection", database + ".public.n_signal");
        // As many rows as have NULL in the column that bounds the chunks.
        config.put("incremental.snapshot.chunk.size", "3");
        startTask(config);

        Map<String, Map<Long, SourceRecord>> events = collect(record -> !isIncrementalSnapshotRead(record), Map.of("n_orders", 9), 90);
        assertThat(idsOf(events, "n_orders")).as("The initial scan of the changefeed delivers every row").hasSize(9);

        sql("INSERT INTO n_signal VALUES ('snapshot-1', 'execute-snapshot', '{\"data-collections\": [\"" + database
                + ".public.n_orders\"], \"type\": \"incremental\", \"surrogate-key\": \"ref\"}')");
        Map<String, Map<Long, SourceRecord>> snapshot = collect(CockroachDBSnapshotValuesIT::isIncrementalSnapshotRead, Map.of("n_orders", 9), 90);

        assertThat(idsOf(snapshot, "n_orders")).as("The rows with NULL and the rows with a value")
                .containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L);
    }

    /**
     * A surrogate key and a custom message key can have the same value in several rows, also {@code NULL} when
     * the column has a unique index (debezium/dbz#3261). The chunks of these snapshots are smaller than the
     * number of rows that share a value, so chunks end among such rows.
     */
    @Test
    public void shouldReadEveryRowWhenRowsShareAValueOfTheColumnsThatOrderTheChunks() throws Exception {
        String database = "snapshot_shared_key_testdb";
        connection = openDatabase(database);
        sql("CREATE TABLE k_signal (id STRING PRIMARY KEY, type STRING NOT NULL, data STRING)");
        sql("CREATE TABLE k_refs (id INT8 PRIMARY KEY, ref INT8 UNIQUE)");
        sql("INSERT INTO k_refs VALUES (1, NULL), (2, NULL), (3, NULL), (4, NULL), (5, NULL), (6, 60), (7, 70), (8, 80), (9, 90)");
        sql("CREATE TABLE k_groups (id INT8 PRIMARY KEY, grp INT8 NOT NULL, INDEX (grp))");
        sql("INSERT INTO k_groups VALUES (1, 1), (2, 1), (3, 1), (4, 1), (5, 2), (6, 2), (7, 2), (8, 3)");
        sql("CREATE TABLE k_keys (id INT8 PRIMARY KEY, grp INT8 NOT NULL, INDEX (grp))");
        sql("INSERT INTO k_keys VALUES (1, 1), (2, 1), (3, 1), (4, 2), (5, 2), (6, 2), (7, 3)");

        Map<String, String> config = baseConnectorConfig("snapshot-shared-key-test", database, "public.k_signal,public.k_refs,public.k_groups,public.k_keys");
        config.put("signal.data.collection", database + ".public.k_signal");
        config.put("incremental.snapshot.chunk.size", "2");
        config.put("message.key.columns", database + ".public.k_keys:grp");
        startTask(config);

        Map<String, Integer> rows = Map.of("k_refs", 9, "k_groups", 8, "k_keys", 7);
        Map<String, Map<Long, SourceRecord>> events = collect(record -> !isIncrementalSnapshotRead(record), rows, 90);
        assertThat(rowsOf(events)).as("The initial scan of the changefeed delivers every row").isEqualTo(new TreeMap<>(rows));

        sql("INSERT INTO k_signal VALUES ('snapshot-1', 'execute-snapshot', '{\"data-collections\": [\"" + database
                + ".public.k_refs\"], \"type\": \"incremental\", \"surrogate-key\": \"ref\"}')");
        Map<String, Map<Long, SourceRecord>> snapshot = collect(CockroachDBSnapshotValuesIT::isIncrementalSnapshotRead, Map.of("k_refs", 9), 90);
        assertThat(idsOf(snapshot, "k_refs")).as("A surrogate key that is NULL in more rows than a chunk has")
                .containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L);

        sql("INSERT INTO k_signal VALUES ('snapshot-2', 'execute-snapshot', '{\"data-collections\": [\"" + database
                + ".public.k_groups\"], \"type\": \"incremental\", \"surrogate-key\": \"grp\"}')");
        snapshot = collect(CockroachDBSnapshotValuesIT::isIncrementalSnapshotRead, Map.of("k_groups", 8), 90);
        assertThat(idsOf(snapshot, "k_groups")).as("A surrogate key that has the same value in more rows than a chunk has")
                .containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L);

        // The snapshot holds the rows of a chunk by their record key, so the rows of one chunk that have the
        // same custom message key replace each other: of the chunks (1, 2), (3, 4), (5, 6) and (7) the rows 1
        // and 5. The last record of every key is the last row that has it, as after the initial scan.
        sql("INSERT INTO k_signal VALUES ('snapshot-3', 'execute-snapshot', '{\"data-collections\": [\"" + database
                + ".public.k_keys\"], \"type\": \"incremental\"}')");
        snapshot = collect(CockroachDBSnapshotValuesIT::isIncrementalSnapshotRead, Map.of("k_keys", 5), 90);
        assertThat(idsOf(snapshot, "k_keys")).as("A custom message key that has the same value in more rows than a chunk has")
                .containsExactly(2L, 3L, 4L, 6L, 7L);
    }

    /**
     * A session of the connector can have other settings than the ones that the JDBC driver gives it, from
     * {@code database.initial.statements} or from the defaults of its role. The text of a {@code FLOAT8} and
     * of a {@code BYTES} value, which bound the chunks, depends on them, and so does the JSON of an
     * {@code INTERVAL} and of a {@code TIMESTAMPTZ} value.
     */
    @Test
    public void shouldReadEveryRowWhateverTheSettingsOfTheSession() throws Exception {
        String database = "snapshot_session_testdb";
        connection = openDatabase(database);
        sql("CREATE TABLE s_signal (id STRING PRIMARY KEY, type STRING NOT NULL, data STRING)");
        // With 15 digits, the second key has the text of the third one, and the text of the last key is a
        // number below that key.
        sql("CREATE TABLE s_float (k FLOAT8 PRIMARY KEY, id INT8 NOT NULL, c_f8 FLOAT8, c_bytes BYTES, c_interval INTERVAL, c_tstz TIMESTAMPTZ, "
                + "c_interval_arr INTERVAL[], c_tstz_arr TIMESTAMPTZ[])");
        sql("INSERT INTO s_float VALUES "
                + "(0.5, 0, 0.1, x'00', '1 day', '2026-06-08 09:01:45+00', ARRAY['1 day 02:00:00'::INTERVAL], ARRAY['2026-06-08 09:01:45+00'::TIMESTAMPTZ]), "
                + "(0.6666666666666666, 1, 0.6666666666666666, x'01ff', '1 year 2 mons 3 days 04:05:06.789', '2026-06-08 09:01:45.883123+00', NULL, NULL), "
                + "(0.6666666666666667, 2, 0.6666666666666667, x'ff0001', '-1 mons +3 days', '2026-03-08 02:30:00-05', NULL, NULL), "
                + "(1.0, 3, 123456789.12345679, x'', '00:00:01', '2026-11-01 05:30:00+00', NULL, NULL), "
                + "(1.3333333333333333, 4, 1.3333333333333333, x'616263', '1 mon', '2026-11-01 06:30:00+00', NULL, NULL)");
        // In base64, the text of the last key is a value below the third key.
        sql("CREATE TABLE s_bytes (k BYTES PRIMARY KEY, id INT8 NOT NULL)");
        sql("INSERT INTO s_bytes VALUES (b'\\x00', 0), (b'\\x01\\x02', 1), (b'abc', 2), (b'\\xff\\x00\\x01', 3)");

        Map<String, String> config = baseConnectorConfig("snapshot-session-test", database, "public.s_signal,public.s_float,public.s_bytes");
        config.put("signal.data.collection", database + ".public.s_signal");
        config.put("incremental.snapshot.chunk.size", "2");
        config.put("database.initial.statements",
                "SET extra_float_digits = 0; SET bytea_output = 'base64'; SET intervalstyle = 'iso_8601'; SET TIME ZONE 'Asia/Kolkata'");
        startTask(config);

        Map<String, Integer> rows = Map.of("s_float", 5, "s_bytes", 4);
        Map<String, Map<Long, SourceRecord>> events = collect(record -> !isIncrementalSnapshotRead(record), rows, 90);
        assertThat(rowsOf(events)).as("The initial scan of the changefeed delivers every row").isEqualTo(new TreeMap<>(rows));

        sql("INSERT INTO s_signal VALUES ('snapshot-1', 'execute-snapshot', '{\"data-collections\": [\"" + database + ".public.s_float\", \""
                + database + ".public.s_bytes\"], \"type\": \"incremental\"}')");
        Map<String, Map<Long, SourceRecord>> snapshot = collect(CockroachDBSnapshotValuesIT::isIncrementalSnapshotRead, rows, 120);

        assertThat(idsOf(snapshot, "s_float")).as("The rows that the snapshot reads from the table with a FLOAT8 key")
                .containsExactly(0L, 1L, 2L, 3L, 4L);
        assertThat(idsOf(snapshot, "s_bytes")).as("The rows that the snapshot reads from the table with a BYTES key")
                .containsExactly(0L, 1L, 2L, 3L);
        for (Map.Entry<String, Map<Long, SourceRecord>> table : events.entrySet()) {
            for (Map.Entry<Long, SourceRecord> row : table.getValue().entrySet()) {
                SourceRecord event = row.getValue();
                SourceRecord read = snapshot.get(table.getKey()).get(row.getKey());
                assertThat(read.key()).as("key of row %s of %s", row.getKey(), table.getKey()).isEqualTo(event.key());
                Struct ofEvent = ((Struct) event.value()).getStruct("after");
                Struct ofRead = ((Struct) read.value()).getStruct("after");
                for (Field field : ofEvent.schema().fields()) {
                    assertThat(ofRead.get(field)).as("%s of row %s of %s", field.name(), row.getKey(), table.getKey()).isEqualTo(ofEvent.get(field));
                }
            }
        }

        // The values of two rows, so that two records that are equal are not two records in another form.
        Struct second = ((Struct) snapshot.get("s_float").get(1L).value()).getStruct("after");
        assertThat(second.get("k")).isEqualTo(0.6666666666666666d);
        assertThat(second.get("c_interval")).isEqualTo("1 year 2 mons 3 days 04:05:06.789");
        assertThat(second.get("c_tstz")).isEqualTo("2026-06-08T09:01:45.883123Z");
        assertThat(second.get("c_bytes")).isEqualTo(ByteBuffer.wrap(new byte[]{ 0x01, (byte) 0xff }));
        Struct first = ((Struct) snapshot.get("s_float").get(0L).value()).getStruct("after");
        assertThat(first.get("c_interval_arr")).isEqualTo("[\"1 day 02:00:00\"]");
        assertThat(first.get("c_tstz_arr")).isEqualTo("[\"2026-06-08T09:01:45Z\"]");
    }

    /**
     * CockroachDB closes the connections of a node that drains, and a load balancer closes the ones that it
     * finds idle (debezium/dbz#3254). The snapshot has to go on with the query that was running,
     * on a new connection that has the session of a chunk query.
     */
    @Test
    public void shouldReadEveryRowWhenTheConnectionIsLostDuringAQuery() throws Exception {
        String database = "snapshot_connection_testdb";
        connection = openDatabase(database);
        sql("CREATE TABLE c_signal (id STRING PRIMARY KEY, type STRING NOT NULL, data STRING)");
        Map<String, Integer> rows = new TreeMap<>();
        for (String table : new String[]{ "c_first", "c_second", "c_third" }) {
            sql("CREATE TABLE " + table + " (id INT8 PRIMARY KEY, c_tstz TIMESTAMPTZ, c_interval INTERVAL)");
            sql("INSERT INTO " + table + " VALUES (1, '2026-06-08 09:01:45+00', '1 mon'), (2, '2026-06-08 09:01:46+00', '2 mons'), "
                    + "(3, '2026-06-08 09:01:47+00', '3 mons')");
            rows.put(table, 3);
        }

        Map<String, String> config = baseConnectorConfig("snapshot-connection-test", database,
                "public.c_signal,public.c_first,public.c_second,public.c_third");
        config.put("signal.data.collection", database + ".public.c_signal");
        config.put("incremental.snapshot.chunk.size", "2");
        config.put("connection.retry.delay.ms", "100");
        // Every session of the connector starts with these settings, also the one that replaces a lost one.
        config.put("database.initial.statements", "SET TIME ZONE 'Asia/Kolkata'; SET intervalstyle = 'iso_8601'");
        startTask(config);

        Map<String, Map<Long, SourceRecord>> events = collect(record -> !isIncrementalSnapshotRead(record), rows, 90);
        assertThat(rowsOf(events)).as("The initial scan of the changefeed delivers every row").isEqualTo(rows);

        // The condition makes a query on the first table take a second for every row, so that the session
        // can be closed while the query runs.
        sql("INSERT INTO c_signal VALUES ('snapshot-1', 'execute-snapshot', '{\"data-collections\": [\"" + database + ".public.c_first\", \""
                + database + ".public.c_second\", \"" + database + ".public.c_third\"], \"type\": \"incremental\", "
                + "\"additional-conditions\": [{\"data-collection\": \"" + database + ".public.c_first\", \"filter\": \"pg_sleep(1.0)\"}]}')");
        boolean lostWhileTheLastKeyWasRead = closeTheSessionThatRuns("LIKE '%DESC LIMIT 1%'");
        // A chunk has two rows. The query that counts the rows of the table has no limit.
        boolean lostWhileAChunkWasRead = closeTheSessionThatRuns("LIKE '%LIMIT 2%'");

        Map<String, Map<Long, SourceRecord>> snapshot = collect(CockroachDBSnapshotValuesIT::isIncrementalSnapshotRead, rows, 120);

        for (String table : rows.keySet()) {
            assertThat(idsOf(snapshot, table)).as("The rows that the snapshot reads from %s", table).containsExactly(1L, 2L, 3L);
        }
        assertThat(lostWhileTheLastKeyWasRead).as("The session was closed while it read the last key of the first table").isTrue();
        assertThat(lostWhileAChunkWasRead).as("The session was closed while it read a chunk of the first table").isTrue();
        for (Map.Entry<String, Map<Long, SourceRecord>> table : events.entrySet()) {
            for (Map.Entry<Long, SourceRecord> row : table.getValue().entrySet()) {
                Struct ofEvent = ((Struct) row.getValue().value()).getStruct("after");
                Struct ofRead = ((Struct) snapshot.get(table.getKey()).get(row.getKey()).value()).getStruct("after");
                for (Field field : ofEvent.schema().fields()) {
                    assertThat(ofRead.get(field)).as("%s of row %s of %s", field.name(), row.getKey(), table.getKey()).isEqualTo(ofEvent.get(field));
                }
            }
        }
        Struct first = ((Struct) snapshot.get("c_first").get(1L).value()).getStruct("after");
        assertThat(first.get("c_tstz")).isEqualTo("2026-06-08T09:01:45Z");
        assertThat(first.get("c_interval")).isEqualTo("1 mon");
    }

    /**
     * A table can lose a column while its incremental snapshot runs
     * (debezium/dbz#3259). CockroachDB does not accept the name of the column from the start
     * of the statement, and the connector reads the definition of a table again only when an event differs
     * from the definition that it has. The snapshot has to read the rest of the table.
     */
    @Test
    public void shouldReadEveryRowWhenTheTableLosesAColumnDuringTheSnapshot() throws Exception {
        List<SourceRecord> records = snapshotDuringWhich("snapshot-drop-column-test", "snapshot_drop_column_testdb", 6,
                "ALTER TABLE s_rows DROP COLUMN c",
                "UPDATE s_rows SET a = '" + CHANGED_VALUE + "' WHERE id = 6");

        assertEveryRowAfterTheColumnChange(records, 6);
        for (SourceRecord record : records) {
            Struct after = ((Struct) record.value()).getStruct("after");
            if (after.getInt64("id") > 2 && isIncrementalSnapshotRead(record)) {
                // The first chunk has the rows 1 and 2, and the statement waits for the query of that chunk.
                assertThat(after.schema().field("c") == null ? null : after.get("c"))
                        .as("The dropped column of row %s, which the snapshot read after the statement", after.getInt64("id")).isNull();
            }
        }
    }

    /**
     * A table can get a column while its incremental snapshot runs (debezium/dbz#3259).
     * The connector reads the definition again for the first event that has the column, and the rows that
     * the snapshot holds then were read with the definition from before.
     * <p>The first event with the column arrives some seconds after the start of the statement. Measured with
     * a table of six rows: about seven seconds on v25.4.22, where the changefeed delivers no signal of the
     * snapshot meanwhile, so that the snapshot waits, and about nine seconds on v26.4.2, where the snapshot
     * goes on and has ended after eight. The table has rows for twelve chunks, each of which takes two
     * seconds, so that the snapshot holds rows when the event arrives.
     */
    @Test
    public void shouldReadEveryRowWhenTheTableGetsAColumnDuringTheSnapshot() throws Exception {
        final int rows = 24;
        List<SourceRecord> records = snapshotDuringWhich("snapshot-add-column-test", "snapshot_add_column_testdb", rows,
                "ALTER TABLE s_rows ADD COLUMN extra INT8",
                "UPDATE s_rows SET a = '" + CHANGED_VALUE + "', extra = 60 WHERE id = 6");

        assertThat(snapshotLogs.containsMessage("has changed while its incremental snapshot runs"))
                .as("The connector has read the definition with the new column while the snapshot held rows that it had read without it").isTrue();
        assertEveryRowAfterTheColumnChange(records, rows);
        Struct last = ((Struct) records.get(records.size() - 1).value()).getStruct("after");
        assertThat(last.schema().field("extra")).as("The column that the table got, in the last record").isNotNull();
        records.stream().map(record -> ((Struct) record.value()).getStruct("after")).filter(after -> after.getInt64("id") == 6 && after.schema().field("extra") != null)
                .forEach(after -> assertThat(after.get("extra")).as("The new column of row 6").isEqualTo(60L));
    }

    /**
     * Runs an incremental snapshot of a table with the given number of rows in chunks of two rows, and the
     * given statements while the query of the first chunk runs. The last statement changes row 6. Returns the
     * records of the table from the start of the snapshot until the snapshot has ended and the event of the
     * change of row 6 has arrived, which has to happen without a failure.
     */
    private List<SourceRecord> snapshotDuringWhich(String scenario, String database, int numberOfRows, String... statements) throws Exception {
        connection = openDatabase(database);
        sql("CREATE TABLE s_signal (id STRING PRIMARY KEY, type STRING NOT NULL, data STRING)");
        sql("CREATE TABLE s_rows (id INT8 PRIMARY KEY, a STRING, b INT8 NOT NULL DEFAULT 0, c STRING)");
        sql("INSERT INTO s_rows SELECT g, 'a' || g, 10 + g, 'c' || g FROM generate_series(1, " + numberOfRows + ") AS g");
        Map<String, Integer> rows = Map.of("s_rows", numberOfRows);

        Map<String, String> config = baseConnectorConfig(scenario, database, "public.s_signal,public.s_rows");
        config.put("signal.data.collection", database + ".public.s_signal");
        config.put("incremental.snapshot.chunk.size", "2");
        // The snapshot and the actions of its signals.
        LogInterceptor logs = new LogInterceptor("io.debezium.pipeline");
        snapshotLogs = new LogInterceptor(CockroachDBSignalBasedIncrementalSnapshotChangeEventSource.class);
        startTask(config);
        assertThat(rowsOf(collect(record -> !isIncrementalSnapshotRead(record), rows, 90)))
                .as("The initial scan of the changefeed delivers every row").isEqualTo(rows);

        // The condition makes a chunk query take a second for every row, so that the statements start while
        // the query of the first chunk runs.
        sql("INSERT INTO s_signal VALUES ('snapshot-1', 'execute-snapshot', '{\"data-collections\": [\"" + database + ".public.s_rows\"], "
                + "\"type\": \"incremental\", \"additional-conditions\": [{\"data-collection\": \"" + database
                + ".public.s_rows\", \"filter\": \"pg_sleep(1.0)\"}]}')");
        assertThat(sessionThatRuns("LIKE '%LIMIT 2%'")).as("The session that runs the query of a chunk").isNotNull();
        long start = System.currentTimeMillis();
        for (String statement : statements) {
            sql(statement);
        }
        LOGGER.info("The statements during the snapshot took {} ms", System.currentTimeMillis() - start);

        String finished = "incremental snapshotting of table '" + database + ".public.s_rows' finished";
        List<SourceRecord> records = new ArrayList<>();
        // A schema change waits for the queries that run on the table, so the statements can end after the
        // snapshot, and CockroachDB delivers the events after a schema change late. The rows of the last chunk
        // are emitted before the query that finds no more rows.
        boolean changed = false;
        for (int i = 0, afterTheEnd = 0; i < 240 && afterTheEnd < 3; i++) {
            if (changed && logs.containsMessage(finished)) {
                afterTheEnd++;
            }
            for (SourceRecord record : pollForRecords(1, 1)) {
                if (record.value() instanceof Struct value && value.schema().field("after") != null && value.getStruct("after") != null
                        && "s_rows".equals(value.getStruct("source").getString("table"))) {
                    records.add(record);
                    changed |= !isIncrementalSnapshotRead(record) && CHANGED_VALUE.equals(value.getStruct("after").getString("a"));
                }
            }
        }
        assertThat(changed).as("The change of row 6 has arrived").isTrue();
        assertThat(logs.containsMessage(finished)).as("The snapshot has read the table to its end").isTrue();
        assertThat(logs.containsMessage("skipping and continuing streaming")).as("The snapshot has skipped the table").isFalse();
        assertThat(logs.containsMessage("failed. Skipping it")).as("The snapshot has given up the table").isFalse();
        assertThat(logs.containsMessage("may not have been processed")).as("A signal of the snapshot has failed").isFalse();
        return records;
    }

    /**
     * Every row has a record since the start of the snapshot, as a row of the snapshot or as a change, and the
     * last record of every row has the values of the row.
     */
    private static void assertEveryRowAfterTheColumnChange(List<SourceRecord> records, int rows) {
        Map<Long, Struct> lastOfRow = new TreeMap<>();
        Set<Long> readBySnapshot = new TreeSet<>();
        for (SourceRecord record : records) {
            Struct after = ((Struct) record.value()).getStruct("after");
            lastOfRow.put(after.getInt64("id"), after);
            if (isIncrementalSnapshotRead(record)) {
                readBySnapshot.add(after.getInt64("id"));
            }
        }
        List<Long> everyRow = new ArrayList<>();
        for (long id = 1; id <= rows; id++) {
            everyRow.add(id);
        }
        assertThat(lastOfRow.keySet()).as("The rows that have a record since the start of the snapshot").containsExactlyElementsOf(everyRow);
        // A change of a row during the snapshot can take the place of its row of the snapshot. The first chunk
        // is read before any change.
        assertThat(readBySnapshot).as("The rows that the snapshot has read").contains(1L, 2L);
        lastOfRow.forEach((id, after) -> {
            assertThat(after.getString("a")).as("a of row %s", id).isEqualTo(id == 6 ? CHANGED_VALUE : "a" + id);
            assertThat(after.getInt64("b")).as("b of row %s", id).isEqualTo(10 + id);
        });
    }

    /**
     * Waits for a session that runs a query with the condition of the snapshot and with the given text, and
     * closes it. Returns whether there was one within half a minute.
     */
    private boolean closeTheSessionThatRuns(String text) throws Exception {
        String session = sessionThatRuns(text);
        if (session == null) {
            return false;
        }
        try (Statement statement = connection.createStatement()) {
            statement.execute("CANCEL SESSION IF EXISTS '" + session + "'");
        }
        return true;
    }

    /**
     * Waits for a session that runs a query with the condition of the snapshot and with the given text.
     * Returns its id, or {@code null} when there was none within half a minute.
     */
    private String sessionThatRuns(String text) throws Exception {
        // The statement that looks for the session has the text of the condition, too.
        String sessions = "SELECT session_id FROM [SHOW CLUSTER SESSIONS] WHERE active_queries LIKE '%pg_sleep%' AND active_queries " + text
                + " AND active_queries NOT LIKE '%SHOW CLUSTER SESSIONS%'";
        try (Statement statement = connection.createStatement()) {
            for (int i = 0; i < 600; i++) {
                try (ResultSet found = statement.executeQuery(sessions)) {
                    if (found.next()) {
                        return found.getString(1);
                    }
                }
                Thread.sleep(50);
            }
        }
        return null;
    }

    /**
     * Polls for the given number of seconds, or until every table has its number of rows, and returns the
     * records that the filter accepts, by their table and by the {@code id} of their row.
     */
    private Map<String, Map<Long, SourceRecord>> collect(Predicate<SourceRecord> filter, Map<String, Integer> rows, int seconds) throws Exception {
        Map<String, Map<Long, SourceRecord>> records = new HashMap<>();
        for (int i = 0; i < seconds && !hasEveryRow(records, rows); i++) {
            for (SourceRecord record : pollForRecords(1, 1)) {
                if (!(record.value() instanceof Struct) || ((Struct) record.value()).schema().field("after") == null) {
                    continue;
                }
                Struct value = (Struct) record.value();
                String table = value.getStruct("source").getString("table");
                Struct after = value.getStruct("after");
                if (after != null && rows.containsKey(table) && filter.test(record)) {
                    records.computeIfAbsent(table, name -> new TreeMap<>()).put(after.getInt64("id"), record);
                }
            }
        }
        return records;
    }

    private static boolean hasEveryRow(Map<String, Map<Long, SourceRecord>> records, Map<String, Integer> rows) {
        return rows.entrySet().stream()
                .allMatch(table -> records.containsKey(table.getKey()) && records.get(table.getKey()).size() >= table.getValue());
    }

    /** The number of rows of every table. */
    private static Map<String, Integer> rowsOf(Map<String, Map<Long, SourceRecord>> records) {
        Map<String, Integer> rows = new TreeMap<>();
        records.forEach((table, byId) -> rows.put(table, byId.size()));
        return rows;
    }

    private static Set<Long> idsOf(Map<String, Map<Long, SourceRecord>> records, String table) {
        return records.containsKey(table) ? new TreeSet<>(records.get(table).keySet()) : new TreeSet<>();
    }

    private static boolean isIncrementalSnapshotRead(SourceRecord record) {
        if (!(record.value() instanceof Struct)) {
            return false;
        }
        Struct value = (Struct) record.value();
        return "r".equals(value.getString("op")) && "incremental".equals(value.getStruct("source").getString("snapshot"));
    }

    private static long microsOf(LocalDateTime time) {
        return time.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + time.getNano() / 1_000;
    }

    private void sql(String statement) throws Exception {
        try (Statement stmt = connection.createStatement()) {
            stmt.execute(statement);
        }
    }
}
