/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb.integration;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.debezium.connector.cockroachdb.CockroachDBStreamingChangeEventSource;
import io.debezium.junit.logging.LogInterceptor;

/**
 * Tables with columns that a changefeed event or {@code SELECT *} does not carry (debezium/dbz#3246,
 * debezium/dbz#3244): the virtual shard column of a hash-sharded index or primary key, a virtual
 * computed column of the declared primary key, the computed region of a {@code REGIONAL BY ROW} table, the
 * column of an expression index, the hidden {@code rowid} of a table without a primary key, and the hidden
 * {@code crdb_region} of a {@code REGIONAL BY ROW} table.
 *
 * @author Virag Tripathi
 */
public class CockroachDBVirtualColumnsIT extends AbstractCockroachDBPipelineIT {

    private static final String SCHEMA_CHANGE_LINE = "Schema change detected";

    private Connection connection;

    @AfterEach
    public void closeConnection() throws Exception {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
        connection = null;
    }

    @Test
    public void shouldNotReadTheTableAgainForEveryEventOfATableWithAHashShardedIndex() throws Exception {
        connection = openDatabase("hash_index_testdb");
        sql("CREATE TABLE events (id INT8 PRIMARY KEY, ts TIMESTAMP NOT NULL, v STRING, INDEX events_ts (ts) USING HASH)");
        sql("INSERT INTO events SELECT g, now(), 'seed ' || g FROM generate_series(1, 3) AS g");

        LogInterceptor logs = new LogInterceptor(CockroachDBStreamingChangeEventSource.class);
        startTask(baseConnectorConfig("hash-index-test", "hash_index_testdb", "public.events"));

        List<SourceRecord> records = new ArrayList<>(pollForRecords(3, 45));
        assertThat(ids(records)).as("Should receive the three seed rows").contains(1L, 2L, 3L);

        sql("INSERT INTO events SELECT g, now(), 'live ' || g FROM generate_series(101, 120) AS g");
        Set<Long> live = new TreeSet<>();
        for (int i = 0; i < 45 && live.size() < 20; i++) {
            List<SourceRecord> polled = pollForRecords(1, 1);
            records.addAll(polled);
            live.addAll(ids(polled));
            live.removeIf(id -> id < 101);
        }
        assertThat(live).as("Should receive the twenty rows that were inserted while the connector streams").hasSize(20);

        for (SourceRecord record : records) {
            assertThat(fieldNames(record.keySchema())).containsExactly("id");
            assertThat(fieldNames(record.valueSchema().field("after").schema()))
                    .as("The shard column of the index is a virtual column, and no event carries its value")
                    .containsExactly("id", "ts", "v");
        }
        assertThat(logs.countOccurrences(SCHEMA_CHANGE_LINE))
                .as("An event without the virtual shard column is no schema change")
                .isZero();
    }

    @Test
    public void shouldUseTheDeclaredPrimaryKeyOfAHashShardedPrimaryKey() throws Exception {
        assertDeclaredKeyOfHashShardedPrimaryKey("hash-pk-test", "hash_pk_testdb", Map.of());
    }

    @Test
    public void shouldUseTheDeclaredPrimaryKeyOfAHashShardedPrimaryKeyWithBeforeImages() throws Exception {
        assertDeclaredKeyOfHashShardedPrimaryKey("hash-pk-diff-test", "hash_pk_diff_testdb",
                Map.of("cockroachdb.changefeed.include.diff", "true"));
    }

    @Test
    public void shouldUseTheDeclaredPrimaryKeyOfAHashShardedPrimaryKeyInSinklessMode() throws Exception {
        assertDeclaredKeyOfHashShardedPrimaryKey("hash-pk-sinkless-test", "hash_pk_sinkless_testdb",
                Map.of("cockroachdb.changefeed.sink.type", "sinkless"));
    }

    @Test
    public void shouldUseTheDeclaredPrimaryKeyWhenTheChangefeedSetsVirtualColumnsToNull() throws Exception {
        // With this option an event carries the virtual columns as null, also the ones that the table of
        // the connector does not have, and the message key leaves them out.
        assertDeclaredKeyOfHashShardedPrimaryKey("hash-pk-null-test", "hash_pk_null_testdb",
                Map.of("cockroachdb.changefeed.sink.options", "virtual_columns = 'null'"));
    }

    private void assertDeclaredKeyOfHashShardedPrimaryKey(String scenario, String database, Map<String, String> settings) throws Exception {
        connection = openDatabase(database);
        sql("CREATE TABLE orders (id INT8 NOT NULL, v STRING, PRIMARY KEY (id) USING HASH WITH (bucket_count = 16))");
        sql("INSERT INTO orders (id, v) VALUES (1, 'a'), (2, 'b')");

        Map<String, String> config = baseConnectorConfig(scenario, database, "public.orders");
        config.putAll(settings);
        if ("sinkless".equals(settings.get("cockroachdb.changefeed.sink.type"))) {
            config.remove("cockroachdb.changefeed.sink.uri");
        }
        LogInterceptor logs = new LogInterceptor(CockroachDBStreamingChangeEventSource.class);
        startTask(config);

        List<SourceRecord> records = new ArrayList<>(pollForRecords(2, 45));
        assertThat(ids(records)).as("Should receive the two seed rows").contains(1L, 2L);

        sql("INSERT INTO orders (id, v) VALUES (3, 'c')");
        sql("UPDATE orders SET v = 'changed' WHERE id = 1");
        sql("DELETE FROM orders WHERE id = 2");
        boolean tombstone = false;
        for (int i = 0; i < 45 && !tombstone; i++) {
            List<SourceRecord> polled = pollForRecords(1, 1);
            records.addAll(polled);
            tombstone = polled.stream().anyMatch(record -> record.value() == null);
        }

        Map<String, Set<Long>> idsByOperation = new HashMap<>();
        Map<Long, Set<String>> valuesById = new HashMap<>();
        for (SourceRecord record : records) {
            assertThat(fieldNames(record.keySchema()))
                    .as("The record key is the declared primary key, without the shard column")
                    .containsExactly("id");
            Long id = ((Struct) record.key()).getInt64("id");
            assertThat(id).isNotNull();
            if (record.value() == null) {
                idsByOperation.computeIfAbsent("tombstone", op -> new TreeSet<>()).add(id);
                continue;
            }
            Struct value = (Struct) record.value();
            assertThat(fieldNames(value.schema().field("after").schema())).containsExactly("id", "v");
            idsByOperation.computeIfAbsent(value.getString("op"), op -> new TreeSet<>()).add(id);
            Struct after = value.getStruct("after");
            if (after != null) {
                assertThat(after.getInt64("id")).as("The key and the row image name the same row").isEqualTo(id);
                valuesById.computeIfAbsent(id, row -> new TreeSet<>()).add(after.getString("v"));
            }
        }
        assertThat(idsByOperation.get("r")).contains(1L, 2L);
        // Without before images CockroachDB reports an update as a create.
        assertThat(valuesById.get(1L)).contains("a", "changed");
        assertThat(valuesById.get(3L)).containsExactly("c");
        assertThat(idsByOperation.get("d")).containsExactly(2L);
        assertThat(idsByOperation.get("tombstone")).containsExactly(2L);
        assertThat(logs.countOccurrences(SCHEMA_CHANGE_LINE)).isZero();
    }

    @Test
    public void shouldTakeAVirtualColumnOfTheDeclaredPrimaryKeyFromTheMessageKey() throws Exception {
        connection = openDatabase("virtual_key_testdb");
        sql("CREATE TABLE people (a INT8 NOT NULL, name STRING NOT NULL, lname STRING NOT NULL AS (lower(name)) VIRTUAL, "
                + "initial STRING AS (left(name, 1)) VIRTUAL, total INT8 AS (a * 2) STORED, PRIMARY KEY (lname, a))");
        sql("INSERT INTO people (a, name) VALUES (1, 'Ann')");

        LogInterceptor logs = new LogInterceptor(CockroachDBStreamingChangeEventSource.class);
        startTask(baseConnectorConfig("virtual-key-test", "virtual_key_testdb", "public.people"));

        List<SourceRecord> records = new ArrayList<>(pollForRecords(1, 45));
        assertThat(records).as("Should receive the seed row").isNotEmpty();

        sql("INSERT INTO people (a, name) VALUES (1, 'Bob')");
        sql("DELETE FROM people WHERE name = 'Ann'");
        boolean tombstone = false;
        for (int i = 0; i < 45 && !tombstone; i++) {
            List<SourceRecord> polled = pollForRecords(1, 1);
            records.addAll(polled);
            tombstone = polled.stream().anyMatch(record -> record.value() == null);
        }

        Map<String, Set<String>> keysByOperation = new HashMap<>();
        for (SourceRecord record : records) {
            assertThat(fieldNames(record.keySchema())).containsExactly("lname", "a");
            Struct key = (Struct) record.key();
            assertThat(key.getInt64("a")).isEqualTo(1L);
            assertThat(key.getString("lname")).as("The value of the virtual key column").isIn("ann", "bob");
            if (record.value() == null) {
                keysByOperation.computeIfAbsent("tombstone", op -> new TreeSet<>()).add(key.getString("lname"));
                continue;
            }
            Struct value = (Struct) record.value();
            assertThat(fieldNames(value.schema().field("after").schema()))
                    .as("The stored computed column and the virtual key column are captured, the other virtual column is not")
                    .containsExactly("a", "name", "lname", "total");
            Struct after = value.getStruct("after");
            if (after != null) {
                assertThat(after.getString("lname")).isEqualTo(after.getString("name").toLowerCase());
                assertThat(after.getInt64("total")).isEqualTo(2L);
            }
            keysByOperation.computeIfAbsent(value.getString("op"), op -> new TreeSet<>()).add(key.getString("lname"));
        }
        assertThat(keysByOperation.get("r")).containsExactly("ann");
        assertThat(keysByOperation.get("c")).containsExactly("bob");
        assertThat(keysByOperation.get("d")).containsExactly("ann");
        assertThat(keysByOperation.get("tombstone")).containsExactly("ann");
        assertThat(logs.countOccurrences(SCHEMA_CHANGE_LINE)).isZero();
    }

    @Test
    public void shouldKeepTheComputedRegionOfARegionalByRowTableInTheRecordKey() throws Exception {
        // The region of such a table is a virtual column of the primary index. A row that moves to another
        // region arrives as a create with the new region in the message key and a delete with the old one, so
        // the region belongs to the record key, and only the shard column of a hash-sharded key does not.
        String database = "computed_region_testdb";
        connection = openDatabase(database);
        sql("ALTER DATABASE " + database + " SET PRIMARY REGION \"us-east1\"");
        String region = "region crdb_internal_region NOT NULL AS (CASE WHEN state = 'NY' THEN 'us-east1' ELSE 'us-east1' END) VIRTUAL";
        sql("CREATE TABLE r_signal (id STRING PRIMARY KEY, type STRING NOT NULL, data STRING)");
        sql("CREATE TABLE accounts (id INT8 PRIMARY KEY, state STRING NOT NULL, " + region + ") LOCALITY REGIONAL BY ROW AS region");
        sql("CREATE TABLE ledgers (id INT8 NOT NULL, state STRING NOT NULL, " + region
                + ", PRIMARY KEY (id) USING HASH WITH (bucket_count = 8)) LOCALITY REGIONAL BY ROW AS region");
        List<String> tables = List.of("accounts", "ledgers");
        for (String table : tables) {
            sql("INSERT INTO " + table + " (id, state) VALUES (1, 'NY'), (2, 'CA')");
        }

        Map<String, String> config = baseConnectorConfig("computed-region-test", database,
                "public.r_signal,public.accounts,public.ledgers");
        config.put("signal.data.collection", database + ".public.r_signal");
        LogInterceptor logs = new LogInterceptor(CockroachDBStreamingChangeEventSource.class);
        startTask(config);

        List<SourceRecord> records = new ArrayList<>(pollForRecords(4, 45));
        for (String table : tables) {
            sql("INSERT INTO " + table + " (id, state) VALUES (3, 'TX')");
            sql("UPDATE " + table + " SET state = 'WA' WHERE id = 1");
            sql("DELETE FROM " + table + " WHERE id = 2");
        }
        Set<String> tombstones = new TreeSet<>();
        for (int i = 0; i < 60 && tombstones.size() < 2; i++) {
            for (SourceRecord record : pollForRecords(1, 1)) {
                records.add(record);
                if (record.value() == null) {
                    tombstones.add(tableOf(record));
                }
            }
        }
        assertThat(tombstones).as("Should receive the tombstone of the deleted row of both tables").containsExactly("accounts", "ledgers");

        sql("INSERT INTO r_signal VALUES ('snapshot-1', 'execute-snapshot', '{\"data-collections\": [\"" + database
                + ".public.accounts\", \"" + database + ".public.ledgers\"]}')");
        Map<String, Set<Long>> snapshotIds = new HashMap<>();
        for (int i = 0; i < 90 && snapshotIds.values().stream().mapToInt(Set::size).sum() < 4; i++) {
            for (SourceRecord record : pollForRecords(1, 1)) {
                records.add(record);
                if (isIncrementalSnapshotRead(record)) {
                    snapshotIds.computeIfAbsent(tableOf(record), name -> new TreeSet<>()).add(((Struct) record.key()).getInt64("id"));
                }
            }
        }

        Map<String, Map<String, Set<Long>>> idsByTableAndOperation = new HashMap<>();
        for (SourceRecord record : records) {
            String table = tableOf(record);
            if (!tables.contains(table)) {
                continue;
            }
            assertThat(fieldNames(record.keySchema()))
                    .as("The record key of %s has the region and the declared primary key, without a shard column", table)
                    .containsExactly("region", "id");
            Struct key = (Struct) record.key();
            assertThat(key.getString("region")).as("The region comes from the message key").isEqualTo("us-east1");
            Long id = key.getInt64("id");
            assertThat(id).isNotNull();
            Map<String, Set<Long>> idsByOperation = idsByTableAndOperation.computeIfAbsent(table, name -> new HashMap<>());
            if (record.value() == null) {
                idsByOperation.computeIfAbsent("tombstone", op -> new TreeSet<>()).add(id);
                continue;
            }
            Struct value = (Struct) record.value();
            assertThat(fieldNames(value.schema().field("after").schema())).containsExactly("id", "state", "region");
            idsByOperation.computeIfAbsent(value.getString("op"), op -> new TreeSet<>()).add(id);
            Struct after = value.getStruct("after");
            if (after != null) {
                assertThat(after.getInt64("id")).as("The key and the row image name the same row").isEqualTo(id);
                assertThat(after.getString("region")).isEqualTo("us-east1");
            }
        }
        for (String table : tables) {
            Map<String, Set<Long>> idsByOperation = idsByTableAndOperation.get(table);
            assertThat(idsByOperation.get("r")).as("Rows of the initial scan and of the incremental snapshot of %s", table).contains(1L, 2L, 3L);
            assertThat(idsByOperation.get("d")).as("Delete of %s", table).containsExactly(2L);
            assertThat(idsByOperation.get("tombstone")).as("Tombstone of %s", table).containsExactly(2L);
            assertThat(snapshotIds.get(table)).as("Rows that the incremental snapshot reads of %s", table).containsExactly(1L, 3L);
        }
        assertThat(logs.countOccurrences(SCHEMA_CHANGE_LINE)).isZero();
    }

    @Test
    public void shouldRefuseVirtualColumnsNullForATableWithAVirtualColumnInThePrimaryKey() throws Exception {
        // With the option, CockroachDB sends the key {"a": 1} for both rows and lname: null in the row.
        String database = "virtual_key_null_testdb";
        connection = openDatabase(database);
        sql("CREATE TABLE people (a INT8 NOT NULL, name STRING NOT NULL, lname STRING NOT NULL AS (lower(name)) VIRTUAL, PRIMARY KEY (lname, a))");
        sql("INSERT INTO people (a, name) VALUES (1, 'Ann'), (1, 'Bob')");

        Map<String, String> config = baseConnectorConfig("virtual-key-null-test", database, "public.people");
        config.put("cockroachdb.changefeed.sink.options", "virtual_columns = 'null'");
        startTask(config);

        Throwable failure = null;
        List<SourceRecord> records = new ArrayList<>();
        for (int i = 0; i < 300 && failure == null; i++) {
            try {
                List<SourceRecord> polled = task.poll();
                if (polled != null) {
                    polled.stream().filter(record -> record.topic().endsWith(".people")).forEach(records::add);
                }
            }
            catch (InterruptedException e) {
                throw e;
            }
            catch (Exception e) {
                failure = e;
            }
            Thread.sleep(200);
        }

        assertThat(records).as("No record of the table").isEmpty();
        assertThat(failure).as("The task should stop").isNotNull();
        StringBuilder messages = new StringBuilder();
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            messages.append(cause.getMessage()).append('\n');
        }
        assertThat(messages.toString()).contains("virtual_columns = 'null'", database + ".public.people", "[lname]",
                "cockroachdb.changefeed.sink.options");
        try (Statement stmt = connection.createStatement();
                ResultSet jobs = stmt.executeQuery("SELECT count(*) FROM [SHOW CHANGEFEED JOBS] WHERE description LIKE '%" + database + "%'")) {
            assertThat(jobs.next()).isTrue();
            assertThat(jobs.getInt(1)).as("The connector creates no changefeed for the table").isZero();
        }
    }

    @Test
    public void shouldNotReadTheTableAgainForEveryEventOfATableWithAnExpressionIndex() throws Exception {
        // CockroachDB keeps the expression of such an index in a column that no catalog view lists. With
        // virtual_columns = 'null' every event carries that column as null.
        String database = "expression_index_testdb";
        connection = openDatabase(database);
        sql("CREATE TABLE notes (id INT8 PRIMARY KEY, v STRING, INDEX notes_lower ((lower(v))))");
        sql("INSERT INTO notes SELECT g, 'Seed ' || g FROM generate_series(1, 3) AS g");

        Map<String, String> config = baseConnectorConfig("expression-index-test", database, "public.notes");
        config.put("cockroachdb.changefeed.sink.options", "virtual_columns = 'null'");
        LogInterceptor logs = new LogInterceptor(CockroachDBStreamingChangeEventSource.class);
        startTask(config);

        List<SourceRecord> records = new ArrayList<>(pollForRecords(3, 45));
        assertThat(ids(records)).as("Should receive the three seed rows").contains(1L, 2L, 3L);

        sql("INSERT INTO notes SELECT g, 'Live ' || g FROM generate_series(101, 120) AS g");
        Set<Long> live = new TreeSet<>();
        for (int i = 0; i < 45 && live.size() < 20; i++) {
            List<SourceRecord> polled = pollForRecords(1, 1);
            records.addAll(polled);
            live.addAll(ids(polled));
            live.removeIf(id -> id < 101);
        }
        assertThat(live).as("Should receive the twenty rows that were inserted while the connector streams").hasSize(20);

        for (SourceRecord record : records) {
            assertThat(fieldNames(record.valueSchema().field("after").schema())).containsExactly("id", "v");
        }
        assertThat(logs.countOccurrences(SCHEMA_CHANGE_LINE))
                .as("The connector reads the table definition for the first event with the field, and not for the next ones")
                .isLessThanOrEqualTo(1);
    }

    @Test
    public void shouldCaptureAVirtualColumnThatBecomesAStoredColumn() throws Exception {
        String database = "virtual_to_stored_testdb";
        connection = openDatabase(database);
        sql("CREATE TABLE members (id INT8 PRIMARY KEY, name STRING NOT NULL, initial STRING AS (left(name, 1)) VIRTUAL)");
        sql("INSERT INTO members (id, name) VALUES (1, 'Ann')");

        startTask(baseConnectorConfig("virtual-to-stored-test", database, "public.members"));

        List<SourceRecord> records = new ArrayList<>(pollForRecords(1, 45));
        assertThat(records).as("Should receive the seed row").isNotEmpty();
        assertThat(fieldNames(records.get(0).valueSchema().field("after").schema()))
                .as("The virtual column is not captured")
                .containsExactly("id", "name");

        sql("ALTER TABLE members DROP COLUMN initial");
        sql("ALTER TABLE members ADD COLUMN initial STRING AS (left(name, 1)) STORED");
        sql("INSERT INTO members (id, name) VALUES (2, 'Bob')");

        String initial = null;
        for (int i = 0; i < 60 && initial == null; i++) {
            for (SourceRecord record : pollForRecords(1, 1)) {
                if (!(record.value() instanceof Struct)) {
                    continue;
                }
                Struct after = ((Struct) record.value()).getStruct("after");
                if (after != null && after.getInt64("id") == 2L && after.schema().field("initial") != null) {
                    initial = after.getString("initial");
                }
            }
        }
        assertThat(initial).as("The column is captured once it is a stored column").isEqualTo("B");
    }

    private static String tableOf(SourceRecord record) {
        return record.topic().substring(record.topic().lastIndexOf('.') + 1);
    }

    private void sql(String statement) throws Exception {
        try (Statement stmt = connection.createStatement()) {
            stmt.execute(statement);
        }
    }

    private static boolean isIncrementalSnapshotRead(SourceRecord record) {
        if (!(record.value() instanceof Struct)) {
            return false;
        }
        Struct value = (Struct) record.value();
        return "r".equals(value.getString("op")) && "incremental".equals(value.getStruct("source").getString("snapshot"));
    }

    /** The values of the {@code id} column in the records that have a row image or a key with it. */
    private static Set<Long> ids(List<SourceRecord> records) {
        Set<Long> ids = new TreeSet<>();
        for (SourceRecord record : records) {
            if (record.key() instanceof Struct && ((Struct) record.key()).schema().field("id") != null) {
                ids.add(((Struct) record.key()).getInt64("id"));
            }
        }
        return ids;
    }

    private static List<String> fieldNames(Schema schema) {
        return schema.fields().stream().map(Field::name).collect(Collectors.toList());
    }
}
