/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.debezium.connector.cockroachdb.CockroachDBSchema;
import io.debezium.junit.logging.LogInterceptor;

/**
 * The connector reads the definition of a table again when an event differs from it. These tests have events
 * that no read explains, and they count the reads (debezium/dbz#3256): events that CockroachDB emitted before
 * the columns of the table changed, and events during a {@code DROP COLUMN}.
 *
 * @author Virag Tripathi
 */
public class CockroachDBDefinitionReadIT extends AbstractCockroachDBPipelineIT {

    /** The line that {@link CockroachDBSchema} logs for every read of a table definition after the start. */
    private static final String READ_LINE = "Refreshing schema for table";

    /** The setting with which CockroachDB stops a schema change before its backfill. */
    private static final String PAUSE_POINTS = "SET CLUSTER SETTING jobs.debug.pausepoints = ";

    private Connection connection;

    @AfterEach
    public void closeConnection() throws Exception {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
        connection = null;
    }

    @Test
    public void shouldNotReadTheTableAgainForEveryEventFromBeforeAColumnChange() throws Exception {
        String database = "definition_read_testdb";
        connection = openDatabase(database);
        sql("CREATE TABLE orders (id INT8 PRIMARY KEY, v STRING, x STRING)");
        sql("INSERT INTO orders SELECT g, 'seed', 'x' || g FROM generate_series(1, 3) AS g");

        Map<String, String> config = baseConnectorConfig("definition-read-test", database, "public.orders");
        startTask(config);
        assertThat(pollForRecords(CockroachDBDefinitionReadIT::hasRow, 3, 45)).as("Should receive the three rows of the initial scan")
                .hasSizeGreaterThanOrEqualTo(3);
        stopTask();

        // The changefeed goes on while the connector is down.
        for (int i = 0; i < 30; i++) {
            sql("UPDATE orders SET v = 'before " + i + "' WHERE id = " + (1 + i % 3));
        }
        sql("ALTER TABLE orders DROP COLUMN x");
        sql("ALTER TABLE orders ADD COLUMN z INT8 NOT NULL DEFAULT 7");
        sql("UPDATE orders SET v = 'after' WHERE id = 1");

        // A task without an offset reads the topic from its start. Every event from before the statements has
        // the field x, which the table no longer has, and not the field z, which the table requires.
        LogInterceptor logs = new LogInterceptor(CockroachDBSchema.class);
        startTask(config);
        List<SourceRecord> records = pollUntilValue("after", 120);

        Set<String> values = values(records);
        assertThat(values).as("Should receive the last update").contains("after");
        for (int i = 0; i < 30; i++) {
            assertThat(values).as("Should receive every update from before the statements").contains("before " + i);
        }
        for (SourceRecord record : records) {
            Struct after = ((Struct) record.value()).getStruct("after");
            assertThat(fieldNames(after)).as("A record has the columns that the table has now").containsExactly("id", "v", "z");
            // An event from before the statement has no value for the new column, and the field has the default of
            // the column: a converter writes the default for it, as Struct.get does.
            assertThat(after.schema().field("z").schema().defaultValue()).as("The new column has its default in the schema").isEqualTo(7L);
            if ("after".equals(after.getString("v"))) {
                assertThat(after.getWithoutDefault("z")).as("The new column in the event of the update after the statements").isEqualTo(7L);
            }
            else {
                assertThat(after.getWithoutDefault("z")).as("The new column in an event with v = %s", after.getString("v")).isIn(null, 7L);
            }
        }
        assertThat(logs.countOccurrences(READ_LINE))
                .as("The connector does not read the table definition for the events that are older than it")
                .isLessThanOrEqualTo(2);
    }

    @Test
    public void shouldNotReadTheTableAgainForOlderEventsOfAChangefeedWithoutTheUpdatedOption() throws Exception {
        // A changefeed that an earlier version of the connector created has no updated option, and the
        // connector reuses it. Its events have no time of the change, only the time at which the changefeed
        // processed them.
        String database = "definition_read_reuse_testdb";
        connection = openDatabase(database);
        sql("CREATE TABLE notes (id INT8 PRIMARY KEY, v STRING, x STRING)");
        sql("INSERT INTO notes SELECT g, 'seed', 'x' || g FROM generate_series(1, 3) AS g");

        Map<String, String> config = baseConnectorConfig("definition-read-reuse-test", database, "public.notes");
        sql("CREATE CHANGEFEED FOR TABLE " + database + ".public.notes INTO '" + config.get("cockroachdb.changefeed.sink.uri")
                + "?topic_prefix=definition-read-reuse-test.' WITH full_table_name, envelope = 'enriched', "
                + "enriched_properties = 'source', initial_scan = 'yes', resolved = '1s', min_checkpoint_frequency = '1s'");
        for (int i = 0; i < 30; i++) {
            sql("UPDATE notes SET v = 'before " + i + "' WHERE id = " + (1 + i % 3));
        }
        sql("ALTER TABLE notes DROP COLUMN x");
        sql("UPDATE notes SET v = 'after' WHERE id = 1");
        // The clocks of two nodes differ. An event counts as older than the table definition when the
        // changefeed processed it five seconds before the connector reads the definition.
        waitForTheChangefeedOf("definition-read-reuse-test");
        Thread.sleep(7_000);

        LogInterceptor logs = new LogInterceptor(CockroachDBSchema.class);
        startTask(config);
        List<SourceRecord> records = pollUntilValue("after", 120);

        Set<String> values = values(records);
        assertThat(values).as("Should receive the last update").contains("after");
        for (int i = 0; i < 30; i++) {
            assertThat(values).as("Should receive every update from before the statement").contains("before " + i);
        }
        for (SourceRecord record : records) {
            assertThat(fieldNames(((Struct) record.value()).getStruct("after"))).containsExactly("id", "v");
        }
        assertThat(logs.countOccurrences(READ_LINE))
                .as("The connector does not read the table definition for the events that are older than it")
                .isLessThanOrEqualTo(2);
    }

    @Test
    public void shouldNotReadTheTableAgainForEveryEventWhileAColumnIsDropped() throws Exception {
        String database = "definition_read_drop_testdb";
        connection = openDatabase(database);
        sql("CREATE TABLE items (id INT8 PRIMARY KEY, v STRING, x STRING)");
        sql("INSERT INTO items SELECT g, 'seed', 'x' || g FROM generate_series(1, 3) AS g");

        // The statement stops before its backfill, as a DROP COLUMN on a large table does for as long as the
        // backfill takes. CockroachDB no longer lists the column, and a changefeed sends it as null.
        sql(PAUSE_POINTS + "'newschemachanger.before.exec'");
        try {
            boolean stopped = false;
            try {
                sql("ALTER TABLE items DROP COLUMN x");
            }
            catch (SQLException e) {
                stopped = e.getMessage().contains("paused");
            }
            assumeTrue(stopped, "This CockroachDB version does not stop a schema change at the pause point");

            Map<String, String> config = baseConnectorConfig("definition-read-drop-test", database, "public.items");
            LogInterceptor logs = new LogInterceptor(CockroachDBSchema.class);
            startTask(config);
            List<SourceRecord> records = new ArrayList<>(pollForRecords(CockroachDBDefinitionReadIT::hasRow, 3, 45));
            assertThat(records).as("Should receive the three rows of the initial scan").hasSizeGreaterThanOrEqualTo(3);

            for (int i = 0; i < 30; i++) {
                sql("UPDATE items SET v = 'during " + i + "' WHERE id = " + (1 + i % 3));
            }
            records.addAll(pollUntilValue("during 29", 90));
            Set<String> values = values(records);
            for (int i = 0; i < 30; i++) {
                assertThat(values).as("Should receive every update that was made during the statement").contains("during " + i);
            }
            assertThat(logs.countOccurrences(READ_LINE))
                    .as("The connector reads the table definition for the first event with the column, and not for the next ones")
                    .isLessThanOrEqualTo(2);

            // The statement goes on and finishes. The events have no such field any more.
            sql(PAUSE_POINTS + "''");
            sql("RESUME JOBS (SELECT job_id FROM [SHOW JOBS] WHERE status = 'paused')");
            waitForTheColumnsOf("items", "id,v");
            sql("UPDATE items SET v = 'after' WHERE id = 1");
            records.addAll(pollUntilValue("after", 90));

            assertThat(values(records)).as("Should receive the update after the statement").contains("after");
            for (SourceRecord record : records) {
                assertThat(fieldNames(((Struct) record.value()).getStruct("after"))).containsExactly("id", "v");
            }
            assertThat(logs.countOccurrences(READ_LINE)).isLessThanOrEqualTo(2);
        }
        finally {
            sql(PAUSE_POINTS + "''");
            sql("RESUME JOBS (SELECT job_id FROM [SHOW JOBS] WHERE status = 'paused')");
        }
    }

    /** Polls until a record whose row has the given value of the column v arrives. One attempt is about a second. */
    private List<SourceRecord> pollUntilValue(String value, int attempts) throws Exception {
        List<SourceRecord> records = new ArrayList<>();
        for (int i = 0; i < attempts && !values(records).contains(value); i++) {
            records.addAll(pollForRecords(CockroachDBDefinitionReadIT::hasRow, 1, 1));
        }
        return records;
    }

    private static boolean hasRow(SourceRecord record) {
        return record.value() instanceof Struct value && value.schema().field("after") != null && value.getStruct("after") != null;
    }

    /** Waits until the changefeed with the topic prefix has emitted every change that was made before this call. */
    private void waitForTheChangefeedOf(String topicPrefix) throws Exception {
        boolean passed = false;
        try (Statement statement = connection.createStatement()) {
            String now;
            try (ResultSet result = statement.executeQuery("SELECT cluster_logical_timestamp()::STRING")) {
                result.next();
                now = result.getString(1);
            }
            for (int i = 0; i < 120 && !passed; i++) {
                try (ResultSet result = statement.executeQuery("SELECT count(*) FROM [SHOW CHANGEFEED JOBS] WHERE status = 'running' "
                        + "AND description LIKE '%topic_prefix=" + topicPrefix + ".%' AND high_water_timestamp >= " + now)) {
                    result.next();
                    passed = result.getLong(1) > 0;
                }
                if (!passed) {
                    Thread.sleep(500);
                }
            }
        }
        assertThat(passed).as("The changefeed should emit every change that was made").isTrue();
    }

    private void waitForTheColumnsOf(String table, String columns) throws Exception {
        String found = null;
        for (int i = 0; i < 120 && !columns.equals(found); i++) {
            // The job of the statement has to be done as well, so that the events have the new columns.
            try (Statement statement = connection.createStatement();
                    ResultSet result = statement.executeQuery("SELECT (SELECT string_agg(column_name, ',' ORDER BY ordinal_position) "
                            + "FROM information_schema.columns WHERE table_schema = 'public' AND table_name = '" + table + "'), "
                            + "(SELECT count(*) FROM [SHOW JOBS] WHERE job_type = 'NEW SCHEMA CHANGE' AND status NOT IN ('succeeded', 'failed', 'canceled'))")) {
                result.next();
                found = result.getLong(2) == 0 ? result.getString(1) : null;
            }
            if (!columns.equals(found)) {
                Thread.sleep(500);
            }
        }
        assertThat(found).as("The statement on the table " + table + " should finish").isEqualTo(columns);
    }

    private void sql(String statement) throws Exception {
        try (Statement stmt = connection.createStatement()) {
            stmt.execute(statement);
        }
    }

    private static Set<String> values(List<SourceRecord> records) {
        Set<String> values = new TreeSet<>();
        for (SourceRecord record : records) {
            if (hasRow(record) && ((Struct) record.value()).getStruct("after").getString("v") != null) {
                values.add(((Struct) record.value()).getStruct("after").getString("v"));
            }
        }
        return values;
    }

    private static List<String> fieldNames(Struct struct) {
        return struct.schema().fields().stream().map(Field::name).collect(Collectors.toList());
    }
}
