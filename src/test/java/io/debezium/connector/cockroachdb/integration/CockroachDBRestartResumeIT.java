/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.LongStream;

import org.apache.kafka.common.metrics.PluginMetrics;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.cockroachdb.CockroachContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

import io.debezium.connector.cockroachdb.CockroachDBConnectorTask;
import io.debezium.connector.cockroachdb.CockroachDBSignalBasedIncrementalSnapshotChangeEventSource;
import io.debezium.junit.logging.LogInterceptor;

/**
 * Regression test for dbz#2154: on restart the connector must resume the intermediate changefeed
 * consumer from its persisted position instead of resetting to {@code earliest} and re-emitting the
 * whole retained topic.
 *
 * <p>The test runs a task, captures the rows it emits and the source offset it would persist, then
 * starts a second task seeded with that offset (simulating a Kafka Connect restart) and asserts the
 * second task does not re-emit the already-processed rows. Before the fix the second task replays the
 * entire topic; after the fix it resumes and emits nothing for the unchanged data.</p>
 *
 * @author Virag Tripathi
 */
@Testcontainers
public class CockroachDBRestartResumeIT {

    private static final Logger LOGGER = LoggerFactory.getLogger(CockroachDBRestartResumeIT.class);

    private static final String DATABASE_NAME = "restartresume_testdb";
    private static final String TABLE_NAME = "restartresume_orders";

    private static final Network NETWORK = Network.newNetwork();

    @Container
    private static final ConfluentKafkaContainer kafka = new ConfluentKafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.4.0"))
            .withNetwork(NETWORK)
            .withNetworkAliases("kafka")
            .withListener("kafka:19092");

    @Container
    private static final CockroachContainer cockroachdb = new CockroachContainer(CockroachDBTestImage.NAME)
            .withNetwork(NETWORK)
            .withNetworkAliases("cockroachdb");

    private Connection connection;
    private CockroachDBConnectorTask task1;
    private CockroachDBConnectorTask task2;
    private CockroachDBConnectorTask task3;
    private CockroachDBConnectorTask task4;

    @BeforeEach
    public void setUp() throws Exception {
        kafka.start();
        cockroachdb.start();

        String defaultJdbcUrl = cockroachdb.getJdbcUrl().replace("/postgres", "/defaultdb");
        try (Connection defaultConn = DriverManager.getConnection(
                defaultJdbcUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = defaultConn.createStatement()) {
            stmt.execute("CREATE DATABASE IF NOT EXISTS " + DATABASE_NAME);
        }

        String testJdbcUrl = cockroachdb.getJdbcUrl().replace("/postgres", "/" + DATABASE_NAME);
        connection = DriverManager.getConnection(testJdbcUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("SET CLUSTER SETTING kv.rangefeed.enabled = true");
            stmt.execute("CREATE TABLE IF NOT EXISTS " + TABLE_NAME + " (id INT PRIMARY KEY, name STRING)");
        }
    }

    @AfterEach
    public void tearDown() throws Exception {
        for (CockroachDBConnectorTask t : new CockroachDBConnectorTask[]{ task1, task2, task3, task4 }) {
            if (t != null) {
                try {
                    t.stop();
                }
                catch (Exception e) {
                    LOGGER.warn("Error stopping task: {}", e.getMessage());
                }
            }
        }
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
    }

    @Test
    public void shouldResumeFromPersistedOffsetInsteadOfReplayingOnRestart() throws Exception {
        String hostBootstrap = kafka.getBootstrapServers().replaceFirst("^PLAINTEXT://", "");
        Map<String, String> config = baseConfig(hostBootstrap);

        // Holds the offset the "previous run" persisted, fed back to the restarted task.
        AtomicReference<Map<String, Object>> persistedOffset = new AtomicReference<>(null);

        // --- Run 1: process the initial inserts and capture the offset that would be persisted. ---
        task1 = new CockroachDBConnectorTask();
        task1.initialize(contextReturning(persistedOffset));
        startTask(task1, config);
        waitForRunningChangefeed(30);

        int rowCount = 5;
        try (Statement stmt = connection.createStatement()) {
            for (int i = 1; i <= rowCount; i++) {
                stmt.execute("INSERT INTO " + TABLE_NAME + " VALUES (" + i + ", 'name-" + i + "')");
            }
        }

        Set<Integer> firstRunIds = new HashSet<>();
        for (int i = 0; i < 60 && firstRunIds.size() < rowCount; i++) {
            for (SourceRecord r : poll(task1)) {
                Integer id = createdId(r);
                if (id != null) {
                    firstRunIds.add(id);
                }
                // Capture the latest source offset; this is what Connect would persist and replay on restart.
                @SuppressWarnings("unchecked")
                Map<String, Object> off = (Map<String, Object>) r.sourceOffset();
                if (off != null) {
                    persistedOffset.set(new HashMap<>(off));
                }
            }
            Thread.sleep(1000);
        }
        assertThat(firstRunIds).as("Run 1 should emit all inserted rows").hasSize(rowCount);
        assertThat(persistedOffset.get())
                .as("Run 1 should persist a consumer position")
                .isNotNull();
        assertThat(persistedOffset.get().keySet().stream().anyMatch(k -> k.startsWith("consumer.offset.")))
                .as("Persisted offset must contain the intermediate consumer position")
                .isTrue();

        task1.stop();
        task1 = null;

        // --- Run 2: restart seeded with the persisted offset, no new DML. Must not replay. ---
        task2 = new CockroachDBConnectorTask();
        task2.initialize(contextReturning(persistedOffset));
        startTask(task2, config);

        Set<Integer> secondRunIds = new HashSet<>();
        for (int i = 0; i < 20; i++) {
            for (SourceRecord r : poll(task2)) {
                Integer id = createdId(r);
                if (id != null) {
                    secondRunIds.add(id);
                }
            }
            Thread.sleep(1000);
        }

        LOGGER.info("Run 2 re-emitted ids (should be empty): {}", secondRunIds);
        assertThat(secondRunIds)
                .as("After restart the connector must resume from the persisted offset and not replay processed rows")
                .isEmpty();
    }

    @Test
    public void shouldCaptureTablesThatAreAddedToTheIncludeListAfterARestart() throws Exception {
        String hostBootstrap = kafka.getBootstrapServers().replaceFirst("^PLAINTEXT://", "");
        Map<String, String> config = baseConfig(hostBootstrap);
        config.put("name", "addedtable-test");
        config.put("database.server.name", "addedtable-test");
        config.put("topic.prefix", "addedtable-test");
        config.put("database.dbname", "addedtable_testdb");
        config.put("snapshot.mode", "initial");
        // The offset that the first run leaves behind must carry a resolved timestamp, which a heartbeat
        // record brings without waiting for another change.
        config.put("heartbeat.interval.ms", "1000");
        config.put("table.include.list", "public.added_orders");

        String adminUrl = cockroachdb.getJdbcUrl().replace("/postgres", "/defaultdb");
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("CREATE DATABASE IF NOT EXISTS addedtable_testdb");
            stmt.execute("CREATE TABLE addedtable_testdb.public.added_orders (id INT PRIMARY KEY, name STRING)");
            stmt.execute("CREATE TABLE addedtable_testdb.public.added_extra (id INT PRIMARY KEY, name STRING)");
            stmt.execute("INSERT INTO addedtable_testdb.public.added_orders VALUES (1, 'scanned by the first run')");
            stmt.execute("INSERT INTO addedtable_testdb.public.added_extra VALUES (1, 'before the first run')");
        }
        AtomicReference<Map<String, Object>> persistedOffset = new AtomicReference<>(null);

        // --- Run 1 captures one table. ---
        task1 = new CockroachDBConnectorTask();
        task1.initialize(contextReturning(persistedOffset));
        startTask(task1, config);
        Map<String, String> firstRun = new HashMap<>();
        pollOperations(task1, firstRun, persistedOffset, 120, () -> firstRun.containsKey("added_orders#1") && hasResolvedCursor(persistedOffset.get()));
        assertThat(firstRun).as("Run 1 should emit the row of its table").containsKey("added_orders#1");
        assertThat(hasResolvedCursor(persistedOffset.get())).as("Run 1 should leave an offset with a resolved timestamp").isTrue();
        task1.stop();
        task1 = null;

        // --- While the connector is stopped: a change in a table that existed all along, and a new table. ---
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("INSERT INTO addedtable_testdb.public.added_extra VALUES (2, 'while the connector was stopped')");
            stmt.execute("CREATE TABLE addedtable_testdb.public.added_new (id INT PRIMARY KEY, name STRING)");
            stmt.execute("INSERT INTO addedtable_testdb.public.added_new VALUES (1, 'while the connector was stopped')");
            stmt.execute("CREATE SCHEMA addedtable_testdb.later_schema");
            stmt.execute("CREATE TABLE addedtable_testdb.later_schema.added_in_schema (id INT PRIMARY KEY, name STRING)");
            stmt.execute("INSERT INTO addedtable_testdb.later_schema.added_in_schema VALUES (1, 'while the connector was stopped')");
        }

        // --- Run 2 names both tables in addition. The changefeed of run 1 keeps running. ---
        config.put("table.include.list", "public.added_orders,public.added_extra,public.added_new,later_schema.added_in_schema");
        task2 = new CockroachDBConnectorTask();
        task2.initialize(contextReturning(persistedOffset));
        startTask(task2, config);

        Map<String, String> operations = new HashMap<>();
        pollOperations(task2, operations, persistedOffset, 120, () -> operations.containsKey("added_extra#2") && operations.containsKey("added_new#1")
                && operations.containsKey("added_in_schema#1"));
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("INSERT INTO addedtable_testdb.public.added_new VALUES (2, 'after the restart')");
        }
        pollOperations(task2, operations, persistedOffset, 60, () -> operations.containsKey("added_new#2"));
        LOGGER.info("Run 2 emitted: {}", operations);

        // A table that existed at the stored cursor resumes there: it gets the change that it missed,
        // not the row from before.
        assertThat(operations).as("change of the added table since the stored cursor").containsEntry("added_extra#2", "c, snapshot=false");
        assertThat(operations).as("row of the added table from before the stored cursor").doesNotContainKey("added_extra#1");
        // A table that was created after the stored cursor has no history before it. With
        // snapshot.mode=initial it is scanned, like on a first start.
        assertThat(operations).as("row of the new table").containsEntry("added_new#1", "r, snapshot=true");
        // The same holds for a table whose schema was created after the stored cursor.
        assertThat(operations).as("row of the table in the new schema").containsEntry("added_in_schema#1", "r, snapshot=true");
        assertThat(operations).as("insert into the new table after the restart").containsEntry("added_new#2", "c, snapshot=false");
        // The table of run 1 is left to its running changefeed and is not read again.
        assertThat(operations).as("row that run 1 emitted").doesNotContainKey("added_orders#1");

        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement();
                var rs = stmt.executeQuery("SELECT count(*) FROM [SHOW CHANGEFEED JOBS] "
                        + "WHERE status = 'running' AND description LIKE '%topic_prefix=addedtable-test.''%'")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getInt(1)).as("the changefeed of run 1, one for the table that existed at the cursor, and one for the tables that were created later")
                    .isEqualTo(3);
        }
    }

    @Test
    public void shouldCaptureAnAddedTableWhosePrivilegeIsNewerThanTheStoredCursor() throws Exception {
        String hostBootstrap = kafka.getBootstrapServers().replaceFirst("^PLAINTEXT://", "");
        Map<String, String> config = baseConfig(hostBootstrap);
        config.put("name", "latergrant-test");
        config.put("database.server.name", "latergrant-test");
        config.put("topic.prefix", "latergrant-test");
        config.put("database.dbname", "latergrant_testdb");
        // A user without the admin role, with the privileges that the documentation names.
        config.put("database.user", "latergrant_connector");
        config.put("database.password", "");
        config.put("heartbeat.interval.ms", "1000");
        config.put("table.include.list", "public.granted_first");

        String adminUrl = cockroachdb.getJdbcUrl().replace("/postgres", "/defaultdb");
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("CREATE DATABASE IF NOT EXISTS latergrant_testdb");
            stmt.execute("CREATE TABLE latergrant_testdb.public.granted_first (id INT PRIMARY KEY, name STRING)");
            stmt.execute("CREATE TABLE latergrant_testdb.public.granted_later (id INT PRIMARY KEY, name STRING)");
            stmt.execute("CREATE USER IF NOT EXISTS latergrant_connector");
            stmt.execute("GRANT CHANGEFEED ON TABLE latergrant_testdb.public.granted_first TO latergrant_connector");
            stmt.execute("GRANT SYSTEM VIEWCLUSTERSETTING TO latergrant_connector");
            stmt.execute("GRANT SYSTEM EXTERNALIOIMPLICITACCESS TO latergrant_connector");
        }
        AtomicReference<Map<String, Object>> persistedOffset = new AtomicReference<>(null);

        // --- Run 1 captures the table that the user may capture. ---
        task1 = new CockroachDBConnectorTask();
        task1.initialize(contextReturning(persistedOffset));
        startTask(task1, config);
        // The changefeed captures what happens after it has started, and nothing tells from the outside when that
        // is. So the inserts are repeated until one arrives.
        Map<String, String> firstRun = new HashMap<>();
        for (int id = 1; id <= 30 && !(firstRun.keySet().stream().anyMatch(key -> key.startsWith("granted_first#"))
                && hasResolvedCursor(persistedOffset.get())); id++) {
            try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                    Statement stmt = db.createStatement()) {
                stmt.execute("INSERT INTO latergrant_testdb.public.granted_first VALUES (" + id + ", 'in the first run')");
            }
            pollOperations(task1, firstRun, persistedOffset, 3, () -> false);
        }
        assertThat(firstRun.keySet()).as("Run 1 should emit an insert").anyMatch(key -> key.startsWith("granted_first#"));
        assertThat(hasResolvedCursor(persistedOffset.get())).as("Run 1 should leave an offset with a resolved timestamp").isTrue();
        final Map<String, Object> firstRunOffset = new HashMap<>(persistedOffset.get());
        task1.stop();
        task1 = null;

        // --- The usual order for another table: grant the privilege, add the table, restart. ---
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("GRANT CHANGEFEED ON TABLE latergrant_testdb.public.granted_later TO latergrant_connector");
            // Without the resolved option, the changefeed of the first table reports no resolved timestamp for
            // the rest of this test. The stored cursor then stays older than the grant, as it does while a
            // topic has a backlog.
            final String firstJob;
            try (var rs = stmt.executeQuery("SELECT job_id FROM [SHOW CHANGEFEED JOBS] WHERE status = 'running' AND description LIKE '%granted_first%'")) {
                assertThat(rs.next()).as("the running changefeed of run 1").isTrue();
                firstJob = rs.getString(1);
            }
            stmt.execute("PAUSE JOB " + firstJob);
            waitForJobStatus(stmt, firstJob, "paused");
            stmt.execute("ALTER CHANGEFEED " + firstJob + " UNSET resolved");
            stmt.execute("RESUME JOB " + firstJob);
            waitForJobStatus(stmt, firstJob, "running");
        }
        config.put("table.include.list", "public.granted_first,public.granted_later");
        task2 = new CockroachDBConnectorTask();
        task2.initialize(contextReturning(persistedOffset));
        startTask(task2, config);

        // CockroachDB checks the privilege as of the cursor of a changefeed, so it rejects the stored cursor for
        // the added table. Its changefeed starts at the current time instead. The inserts are repeated until one
        // arrives, because nothing tells from the outside when that changefeed has started.
        Map<String, List<String>> operations = new HashMap<>();
        AtomicReference<Map<String, Object>> offsetOfTheAddedTable = new AtomicReference<>(null);
        for (int id = 1; id <= 30 && operations.keySet().stream().noneMatch(key -> key.startsWith("granted_later#")); id++) {
            try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                    Statement stmt = db.createStatement()) {
                stmt.execute("INSERT INTO latergrant_testdb.public.granted_later VALUES (" + id + ", 'after the restart')");
            }
            pollEveryOperation(task2, operations, "granted_later", offsetOfTheAddedTable, 3, () -> false);
        }
        LOGGER.info("Run 2 emitted: {}", operations);
        assertThat(operations.entrySet()).as("an insert into the added table")
                .anyMatch(entry -> entry.getKey().startsWith("granted_later#") && entry.getValue().contains("c"));
        task2.stop();
        task2 = null;

        // The changefeed of the added table started later than the stored cursor, which has not reached that
        // start: the offsets hold the start, next to the position in the topic of the table.
        final BigDecimal storedCursor = new BigDecimal(String.valueOf(firstRunOffset.get("offset.cursor")));
        assertThat(offsetOfTheAddedTable.get()).as("the offset of an event of the added table")
                .containsKey("changefeed.start.latergrant-test.latergrant_testdb.public.granted_later")
                .containsKey("consumer.offset.latergrant-test.latergrant_testdb.public.granted_later:0");
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            final String jobId;
            try (var rs = stmt.executeQuery("SELECT job_id, description FROM [SHOW CHANGEFEED JOBS] "
                    + "WHERE status = 'running' AND description LIKE '%granted_later%'")) {
                assertThat(rs.next()).as("a running changefeed for the added table").isTrue();
                jobId = rs.getString(1);
                final Matcher cursor = Pattern.compile("cursor = '([0-9.]+)'").matcher(rs.getString(2));
                assertThat(cursor.find()).as("the changefeed of the added table has a cursor: %s", rs.getString(2)).isTrue();
                assertThat(new BigDecimal(cursor.group(1))).as("it started later than the stored cursor, which CockroachDB rejected")
                        .isGreaterThan(storedCursor);
            }
            stmt.execute("CANCEL JOB " + jobId);
            waitForJobStatus(stmt, jobId, "canceled", "reverting");
            stmt.execute("INSERT INTO latergrant_testdb.public.granted_later VALUES (1000, 'after the changefeed ended')");
        }

        // --- Run 3: CockroachDB still rejects a cursor from before the grant for the added table, whose changes
        // are owed by now. The offsets hold the start of its first changefeed, and the new one starts there. ---
        persistedOffset.set(offsetOfTheAddedTable.get());
        task3 = new CockroachDBConnectorTask();
        task3.initialize(contextReturning(persistedOffset));
        startTask(task3, config);
        Map<String, String> thirdRun = new HashMap<>();
        pollOperations(task3, thirdRun, persistedOffset, 90, () -> thirdRun.containsKey("granted_later#1000"));
        LOGGER.info("Run 3 emitted: {}", thirdRun);
        assertThat(thirdRun).as("the insert that was made after the changefeed had ended").containsEntry("granted_later#1000", "c, snapshot=false");
    }

    @Test
    public void shouldNotScanAnAddedTableThatTheUserCouldNotSeeAtTheStoredCursor() throws Exception {
        String hostBootstrap = kafka.getBootstrapServers().replaceFirst("^PLAINTEXT://", "");
        Map<String, String> config = baseConfig(hostBootstrap);
        config.put("name", "hidden-test");
        config.put("database.server.name", "hidden-test");
        config.put("topic.prefix", "hidden-test");
        config.put("database.dbname", "hidden_testdb");
        config.put("database.user", "hidden_connector");
        config.put("database.password", "");
        config.put("heartbeat.interval.ms", "1000");
        config.put("table.include.list", "public.seen_first");

        // Without CONNECT for public, the catalog shows a user only the tables on which it has a privilege.
        String adminUrl = cockroachdb.getJdbcUrl().replace("/postgres", "/defaultdb");
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("CREATE DATABASE IF NOT EXISTS hidden_testdb");
            stmt.execute("REVOKE CONNECT ON DATABASE hidden_testdb FROM public");
            stmt.execute("CREATE TABLE hidden_testdb.public.seen_first (id INT PRIMARY KEY, name STRING)");
            stmt.execute("CREATE TABLE hidden_testdb.public.seen_later (id INT PRIMARY KEY, name STRING)");
            stmt.execute("INSERT INTO hidden_testdb.public.seen_later VALUES (1, 'before the table was added')");
            stmt.execute("CREATE USER IF NOT EXISTS hidden_connector");
            stmt.execute("GRANT CHANGEFEED ON TABLE hidden_testdb.public.seen_first TO hidden_connector");
            stmt.execute("GRANT SYSTEM VIEWCLUSTERSETTING TO hidden_connector");
            stmt.execute("GRANT SYSTEM EXTERNALIOIMPLICITACCESS TO hidden_connector");
        }
        AtomicReference<Map<String, Object>> persistedOffset = new AtomicReference<>(null);

        task1 = new CockroachDBConnectorTask();
        task1.initialize(contextReturning(persistedOffset));
        startTask(task1, config);
        Map<String, String> firstRun = new HashMap<>();
        for (int id = 1; id <= 30 && !(firstRun.keySet().stream().anyMatch(key -> key.startsWith("seen_first#"))
                && hasResolvedCursor(persistedOffset.get())); id++) {
            try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                    Statement stmt = db.createStatement()) {
                stmt.execute("INSERT INTO hidden_testdb.public.seen_first VALUES (" + id + ", 'in the first run')");
            }
            pollOperations(task1, firstRun, persistedOffset, 3, () -> false);
        }
        assertThat(hasResolvedCursor(persistedOffset.get())).as("Run 1 should leave an offset with a resolved timestamp").isTrue();
        task1.stop();
        task1 = null;

        // The table existed at the stored cursor, and the user could not see it then.
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("GRANT CHANGEFEED ON TABLE hidden_testdb.public.seen_later TO hidden_connector");
        }
        config.put("table.include.list", "public.seen_first,public.seen_later");
        task2 = new CockroachDBConnectorTask();
        task2.initialize(contextReturning(persistedOffset));
        startTask(task2, config);

        Map<String, String> operations = new HashMap<>();
        for (int id = 2; id <= 31 && operations.keySet().stream().noneMatch(key -> key.startsWith("seen_later#") && !"seen_later#1".equals(key)); id++) {
            try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                    Statement stmt = db.createStatement()) {
                stmt.execute("INSERT INTO hidden_testdb.public.seen_later VALUES (" + id + ", 'after the restart')");
            }
            pollOperations(task2, operations, persistedOffset, 3, () -> false);
        }
        LOGGER.info("Run 2 emitted: {}", operations);
        assertThat(operations.entrySet()).as("an insert into the added table")
                .anyMatch(entry -> entry.getKey().startsWith("seen_later#") && "c, snapshot=false".equals(entry.getValue()));
        // snapshot.mode=no_data: a table that existed at the stored cursor is not scanned. Only a table that
        // was created after the cursor is, because all of its rows are newer than the cursor.
        assertThat(operations).as("the row from before the table was added").doesNotContainKey("seen_later#1");
    }

    @Test
    public void shouldNotLoseADeleteWhenTheChangefeedOfATableThatWasCreatedLaterIsReplaced() throws Exception {
        String hostBootstrap = kafka.getBootstrapServers().replaceFirst("^PLAINTEXT://", "");
        Map<String, String> config = baseConfig(hostBootstrap);
        config.put("name", "laterscan-test");
        config.put("database.server.name", "laterscan-test");
        config.put("topic.prefix", "laterscan-test");
        config.put("database.dbname", "laterscan_testdb");
        config.put("snapshot.mode", "initial");
        config.put("heartbeat.interval.ms", "1000");
        config.put("table.include.list", "public.scan_first");

        String adminUrl = cockroachdb.getJdbcUrl().replace("/postgres", "/defaultdb");
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("CREATE DATABASE IF NOT EXISTS laterscan_testdb");
            stmt.execute("CREATE TABLE laterscan_testdb.public.scan_first (id INT PRIMARY KEY, name STRING)");
            stmt.execute("INSERT INTO laterscan_testdb.public.scan_first VALUES (1, 'scanned by the first run')");
        }
        AtomicReference<Map<String, Object>> persistedOffset = new AtomicReference<>(null);

        // --- Run 1 leaves a cursor. ---
        task1 = new CockroachDBConnectorTask();
        task1.initialize(contextReturning(persistedOffset));
        startTask(task1, config);
        Map<String, String> firstRun = new HashMap<>();
        pollOperations(task1, firstRun, persistedOffset, 120, () -> firstRun.containsKey("scan_first#1") && hasResolvedCursor(persistedOffset.get()));
        assertThat(hasResolvedCursor(persistedOffset.get())).as("Run 1 should leave an offset with a resolved timestamp").isTrue();
        final Map<String, Object> firstRunOffset = new HashMap<>(persistedOffset.get());
        final Object storedCursor = firstRunOffset.get("offset.cursor");
        task1.stop();
        task1 = null;

        // --- A table is created while the connector is stopped. ---
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("CREATE TABLE laterscan_testdb.public.scan_new (id INT PRIMARY KEY, name STRING)");
            stmt.execute("INSERT INTO laterscan_testdb.public.scan_new VALUES (1, 'deleted later'), (2, 'kept')");
        }

        // --- Run 2 scans the new table. The task stops right after the scan: the offset of a scan row is what
        // Kafka Connect has stored then. Its cursor is still the one of run 1, which is older than the table. ---
        config.put("table.include.list", "public.scan_first,public.scan_new");
        task2 = new CockroachDBConnectorTask();
        task2.initialize(contextReturning(persistedOffset));
        startTask(task2, config);
        Map<String, List<String>> secondRun = new HashMap<>();
        AtomicReference<Map<String, Object>> offsetOfTheScan = new AtomicReference<>(null);
        pollEveryOperation(task2, secondRun, "scan_new", offsetOfTheScan, 120,
                () -> secondRun.containsKey("scan_new#1") && secondRun.containsKey("scan_new#2"));
        assertThat(secondRun.get("scan_new#1")).as("the scan of the new table").containsExactly("r");
        assertThat(offsetOfTheScan.get().get("offset.cursor")).as("the cursor has not reached the scan").isEqualTo(storedCursor);
        assertThat(offsetOfTheScan.get()).as("the offsets hold the start of the scan")
                .containsKey("changefeed.start.laterscan-test.laterscan_testdb.public.scan_new");
        final Object startOfTheScan = offsetOfTheScan.get().get("changefeed.start.laterscan-test.laterscan_testdb.public.scan_new");
        task2.stop();
        task2 = null;

        // --- Run 3 starts from the offset of run 1 again, as if run 2 had ended before Kafka Connect stored an
        // offset. It finds the changefeed of the new table running, and takes its start from the job. ---
        persistedOffset.set(firstRunOffset);
        task3 = new CockroachDBConnectorTask();
        task3.initialize(contextReturning(persistedOffset));
        startTask(task3, config);
        Map<String, List<String>> reused = new HashMap<>();
        offsetOfTheScan.set(null);
        pollEveryOperation(task3, reused, "scan_new", offsetOfTheScan, 120,
                () -> reused.containsKey("scan_new#1") && reused.containsKey("scan_new#2"));
        assertThat(offsetOfTheScan.get()).as("the offset of a row of the scan, read again from the topic").isNotNull();
        assertThat(offsetOfTheScan.get().get("changefeed.start.laterscan-test.laterscan_testdb.public.scan_new"))
                .as("the start of the reused changefeed").isEqualTo(startOfTheScan);
        task3.stop();
        task3 = null;

        // --- An option is added to the changefeed of the new table, the way the connector asks for it when a
        // reused changefeed lacks one. ALTER CHANGEFEED takes the initial_scan option out of the description of
        // the job, so the job no longer tells that it began with a scan. ---
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            final String jobId;
            try (var rs = stmt.executeQuery("SELECT job_id FROM [SHOW CHANGEFEED JOBS] WHERE status = 'running' AND description LIKE '%scan_new%'")) {
                assertThat(rs.next()).as("a running changefeed for the new table").isTrue();
                jobId = rs.getString(1);
            }
            stmt.execute("PAUSE JOB " + jobId);
            waitForJobStatus(stmt, jobId, "paused");
            stmt.execute("ALTER CHANGEFEED " + jobId + " SET resolved = '5s'");
            stmt.execute("RESUME JOB " + jobId);
            waitForJobStatus(stmt, jobId, "running");
            try (var rs = stmt.executeQuery("SELECT description FROM [SHOW CHANGEFEED JOB " + jobId + "]")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString(1)).as("the description of the altered job").contains("cursor = ").doesNotContain("initial_scan");
            }
        }

        // --- Another run from the offset of run 1. Neither the job nor the offsets tell how the changefeed
        // began, so the connector takes it for one that began with a scan. ---
        persistedOffset.set(firstRunOffset);
        task3 = new CockroachDBConnectorTask();
        task3.initialize(contextReturning(persistedOffset));
        startTask(task3, config);
        Map<String, List<String>> altered = new HashMap<>();
        offsetOfTheScan.set(null);
        pollEveryOperation(task3, altered, "scan_new", offsetOfTheScan, 120,
                () -> altered.containsKey("scan_new#1") && altered.containsKey("scan_new#2"));
        assertThat(offsetOfTheScan.get()).as("the offset of a row of the scan, read once more from the topic").isNotNull();
        assertThat(offsetOfTheScan.get().get("changefeed.start.laterscan-test.laterscan_testdb.public.scan_new"))
                .as("the start of the reused changefeed after it was altered").isEqualTo(startOfTheScan);
        task3.stop();
        task3 = null;

        // --- The changefeed of the new table ends. Afterwards a scanned row is deleted. ---
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            final String jobId;
            try (var rs = stmt.executeQuery("SELECT job_id FROM [SHOW CHANGEFEED JOBS] WHERE status = 'running' AND description LIKE '%scan_new%'")) {
                assertThat(rs.next()).as("a running changefeed for the new table").isTrue();
                jobId = rs.getString(1);
            }
            stmt.execute("CANCEL JOB " + jobId);
            waitForJobStatus(stmt, jobId, "canceled", "reverting");
            stmt.execute("DELETE FROM laterscan_testdb.public.scan_new WHERE id = 1");
            stmt.execute("INSERT INTO laterscan_testdb.public.scan_new VALUES (3, 'after the changefeed ended')");
        }

        // --- Run 4: the stored cursor is still older than the table. A scan as of now would not show that row 1
        // is gone. The offsets hold the start of the first scan, and the new changefeed starts there. ---
        persistedOffset.set(offsetOfTheScan.get());
        task4 = new CockroachDBConnectorTask();
        task4.initialize(contextReturning(persistedOffset));
        startTask(task4, config);
        Map<String, List<String>> lastRun = new HashMap<>();
        pollEveryOperation(task4, lastRun, "scan_new", new AtomicReference<>(null), 90,
                () -> lastRun.getOrDefault("scan_new#1", List.of()).contains("d") && lastRun.containsKey("scan_new#3"));
        LOGGER.info("Run 4 emitted: {}", lastRun);
        assertThat(lastRun.get("scan_new#1")).as("the delete that was made after the changefeed had ended").isNotNull().contains("d");
        assertThat(lastRun).as("the insert that was made after the changefeed had ended").containsKey("scan_new#3");
    }

    @Test
    public void shouldKeepTheConfiguredCursorWhenThePrivilegeIsNewerThanIt() throws Exception {
        String hostBootstrap = kafka.getBootstrapServers().replaceFirst("^PLAINTEXT://", "");
        Map<String, String> config = baseConfig(hostBootstrap);
        config.put("name", "fixedcursor-test");
        config.put("database.server.name", "fixedcursor-test");
        config.put("topic.prefix", "fixedcursor-test");
        config.put("database.dbname", "fixedcursor_testdb");
        config.put("database.user", "fixedcursor_connector");
        config.put("database.password", "");
        config.put("table.include.list", "public.fixed_orders");

        String adminUrl = cockroachdb.getJdbcUrl().replace("/postgres", "/defaultdb");
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("CREATE DATABASE IF NOT EXISTS fixedcursor_testdb");
            stmt.execute("CREATE TABLE fixedcursor_testdb.public.fixed_orders (id INT PRIMARY KEY, name STRING)");
            stmt.execute("CREATE USER IF NOT EXISTS fixedcursor_connector");
            stmt.execute("GRANT SYSTEM VIEWCLUSTERSETTING TO fixedcursor_connector");
            stmt.execute("GRANT SYSTEM EXTERNALIOIMPLICITACCESS TO fixedcursor_connector");
            try (var rs = stmt.executeQuery("SELECT cluster_logical_timestamp()::STRING")) {
                assertThat(rs.next()).isTrue();
                // The changes since this time are what the configuration asks for.
                config.put("cockroachdb.changefeed.cursor", rs.getString(1));
            }
            stmt.execute("INSERT INTO fixedcursor_testdb.public.fixed_orders VALUES (1, 'after the configured cursor')");
            stmt.execute("GRANT CHANGEFEED ON TABLE fixedcursor_testdb.public.fixed_orders TO fixedcursor_connector");
        }

        // CockroachDB checks the privilege as of the cursor and rejects the changefeed. A start at the current
        // time instead would leave out the insert, without an error.
        task1 = new CockroachDBConnectorTask();
        task1.initialize(contextReturning(new AtomicReference<>(null)));
        startTask(task1, config);
        Map<String, String> operations = new HashMap<>();
        String failure = null;
        for (int id = 2; id <= 21 && failure == null; id++) {
            try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                    Statement stmt = db.createStatement()) {
                stmt.execute("INSERT INTO fixedcursor_testdb.public.fixed_orders VALUES (" + id + ", 'while the connector tries to start')");
            }
            try {
                pollOperations(task1, operations, new AtomicReference<>(null), 3, () -> false);
            }
            catch (ConnectException e) {
                failure = messagesOf(e);
            }
        }
        LOGGER.info("The connector emitted {} and failed with: {}", operations, failure);
        assertThat(operations).as("events from a changefeed that started at another time than the configured cursor").isEmpty();
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement();
                var rs = stmt.executeQuery("SELECT count(*) FROM [SHOW CHANGEFEED JOBS] WHERE description LIKE '%fixed_orders%'")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getInt(1)).as("changefeeds for the table").isZero();
        }
        assertThat(failure).as("the error of the task").isNotNull().contains("CHANGEFEED privilege");
    }

    @Test
    public void shouldEmitTheChangesThatAStoppedChangefeedHadNotDeliveredYet() throws Exception {
        String hostBootstrap = kafka.getBootstrapServers().replaceFirst("^PLAINTEXT://", "");
        Map<String, String> config = baseConfig(hostBootstrap);
        config.put("name", "lowcursor-test");
        config.put("database.server.name", "lowcursor-test");
        config.put("topic.prefix", "lowcursor-test");
        config.put("database.dbname", "lowcursor_testdb");
        config.put("heartbeat.interval.ms", "1000");
        config.put("cockroachdb.changefeed.max.tables.per.changefeed", "1");
        config.put("table.include.list", "public.low_active,public.low_stopped");

        String adminUrl = cockroachdb.getJdbcUrl().replace("/postgres", "/defaultdb");
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("CREATE DATABASE IF NOT EXISTS lowcursor_testdb");
            // One changefeed for each table. The connector reuses them. Both report a resolved timestamp
            // every second, which the changefeeds that the connector creates do every 30 seconds.
            for (String table : List.of("low_active", "low_stopped")) {
                stmt.execute("CREATE TABLE lowcursor_testdb.public." + table + " (id INT PRIMARY KEY, name STRING)");
                stmt.execute("CREATE CHANGEFEED FOR TABLE lowcursor_testdb.public." + table + " INTO '"
                        + config.get("cockroachdb.changefeed.sink.uri") + "?topic_prefix=lowcursor-test.' "
                        + "WITH full_table_name, envelope = 'enriched', enriched_properties = 'source', updated, "
                        + "initial_scan = 'no', resolved = '1s', min_checkpoint_frequency = '1s'");
            }
        }
        AtomicReference<Map<String, Object>> persistedOffset = new AtomicReference<>(null);

        // --- Run 1: both changefeeds run. ---
        task1 = new CockroachDBConnectorTask();
        task1.initialize(contextReturning(persistedOffset));
        startTask(task1, config);
        Map<String, String> operations = new HashMap<>();
        pollOperations(task1, operations, persistedOffset, 120, () -> hasResolvedCursor(persistedOffset.get()));
        assertThat(hasResolvedCursor(persistedOffset.get())).as("Run 1 should leave an offset with a resolved timestamp").isTrue();

        // --- One changefeed stops. The other one keeps running and keeps sending resolved timestamps. ---
        BigDecimal changedAt;
        String stoppedJob;
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            try (var rs = stmt.executeQuery("SELECT job_id::STRING FROM [SHOW CHANGEFEED JOBS] WHERE status = 'running' "
                    + "AND description LIKE '%low_stopped%' AND description LIKE '%topic_prefix=lowcursor-test.''%'")) {
                assertThat(rs.next()).as("changefeed of low_stopped").isTrue();
                stoppedJob = rs.getString(1);
            }
            stmt.execute("PAUSE JOB " + stoppedJob);
            waitForJobStatus(stmt, stoppedJob, "paused");
            stmt.execute("INSERT INTO lowcursor_testdb.public.low_stopped VALUES (1, 'while its changefeed was stopped')");
            try (var rs = stmt.executeQuery("SELECT crdb_internal_mvcc_timestamp::STRING FROM lowcursor_testdb.public.low_stopped WHERE id = 1")) {
                assertThat(rs.next()).isTrue();
                changedAt = new BigDecimal(rs.getString(1));
            }
            stmt.execute("INSERT INTO lowcursor_testdb.public.low_active VALUES (1, 'while the other changefeed was stopped')");
        }
        // The connector keeps running long enough for the running changefeed to report resolved timestamps
        // that are later than the change.
        pollOperations(task1, operations, persistedOffset, 60, () -> operations.containsKey("low_active#1"));
        assertThat(operations).as("the running changefeed still delivers").containsKey("low_active#1");
        pollOperations(task1, operations, persistedOffset, 12, () -> false);
        assertThat(operations).as("the stopped changefeed does not deliver").doesNotContainKey("low_stopped#1");
        task1.stop();
        task1 = null;

        // The stored cursor is where the next start creates a changefeed for the tables that have none. It
        // must not be past a change that one of the changefeeds has not delivered.
        BigDecimal storedCursor = new BigDecimal(String.valueOf(persistedOffset.get().get("offset.cursor")));
        LOGGER.info("Stored cursor {}, change of the stopped changefeed at {}", storedCursor, changedAt);

        // --- The stopped changefeed is canceled, so the next start replaces it. ---
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("CANCEL JOB " + stoppedJob);
            // A canceled job can stay in the status reverting for a while. It does not run again from there.
            waitForJobStatus(stmt, stoppedJob, "reverting", "canceled");
        }

        // --- Run 2 creates a changefeed for the table that has none, at the stored cursor. ---
        task2 = new CockroachDBConnectorTask();
        task2.initialize(contextReturning(persistedOffset));
        startTask(task2, config);
        Map<String, String> afterRestart = new HashMap<>();
        pollOperations(task2, afterRestart, persistedOffset, 60, () -> afterRestart.containsKey("low_stopped#1"));
        LOGGER.info("Run 2 emitted: {}", afterRestart);

        assertThat(afterRestart).as("the change that the stopped changefeed had not delivered").containsEntry("low_stopped#1", "c, snapshot=false");
        assertThat(storedCursor).as("stored cursor when one changefeed had stopped").isLessThan(changedAt);
    }

    /**
     * An incremental snapshot continues after a restart of the connector, with the rows after the last row that
     * it had emitted (debezium/dbz#3262). The offsets that the restart finds are the offsets of the record of
     * that row, as Kafka Connect stores them when the connector stops after that record.
     */
    @Test
    public void shouldContinueAnIncrementalSnapshotAfterARestart() throws Exception {
        final int rows = 12;
        String hostBootstrap = kafka.getBootstrapServers().replaceFirst("^PLAINTEXT://", "");
        Map<String, String> config = baseConfig(hostBootstrap);
        config.put("name", "snapshotrestart-test");
        config.put("database.server.name", "snapshotrestart-test");
        config.put("topic.prefix", "snapshotrestart-test");
        config.put("database.dbname", "snapshotrestart_testdb");
        config.put("table.include.list", "public.restart_signal,public.restart_rows");
        config.put("signal.data.collection", "snapshotrestart_testdb.public.restart_signal");
        config.put("incremental.snapshot.chunk.size", "2");
        config.put("cockroachdb.changefeed.enriched.properties", "source,schema");

        String adminUrl = cockroachdb.getJdbcUrl().replace("/postgres", "/defaultdb");
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("CREATE DATABASE IF NOT EXISTS snapshotrestart_testdb");
            stmt.execute("CREATE TABLE snapshotrestart_testdb.public.restart_rows (id INT8 PRIMARY KEY, name STRING NOT NULL)");
            stmt.execute("INSERT INTO snapshotrestart_testdb.public.restart_rows SELECT i, 'name-' || i::STRING FROM generate_series(1, " + rows + ") AS g(i)");
            stmt.execute("CREATE TABLE snapshotrestart_testdb.public.restart_signal (id STRING PRIMARY KEY, type STRING NOT NULL, data STRING)");
        }
        AtomicReference<Map<String, Object>> persistedOffset = new AtomicReference<>(null);

        // --- Run 1 starts the snapshot. ---
        task1 = new CockroachDBConnectorTask();
        task1.initialize(contextReturning(persistedOffset));
        startTask(task1, config);
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            // The changefeed delivers a row that is written after it has started.
            boolean runs = false;
            for (int i = 0; i < 60 && !runs; i++) {
                try (var rs = stmt.executeQuery("SELECT count(*) FROM [SHOW CHANGEFEED JOBS] WHERE status = 'running' "
                        + "AND description LIKE '%topic_prefix=snapshotrestart-test.''%'")) {
                    runs = rs.next() && rs.getInt(1) > 0;
                }
                if (!runs) {
                    Thread.sleep(500);
                }
            }
            assertThat(runs).as("Run 1 should start a changefeed").isTrue();
            stmt.execute("INSERT INTO snapshotrestart_testdb.public.restart_signal VALUES ('snapshot-1', 'execute-snapshot', "
                    + "'{\"data-collections\": [\"snapshotrestart_testdb.public.restart_rows\"], \"type\": \"incremental\"}')");
        }
        List<SourceRecord> firstRun = new ArrayList<>();
        for (int i = 0; i < 120 && IncrementalSnapshotRecords.ids(firstRun, "restart_rows").size() < 3; i++) {
            firstRun.addAll(poll(task1));
            Thread.sleep(1000);
        }
        assertThat(IncrementalSnapshotRecords.ids(firstRun, "restart_rows")).as("Rows of the snapshot in run 1").startsWith(1L, 2L, 3L);
        task1.stop();
        task1 = null;
        // The connector has stopped after the record of row 3, which is the first row of the second chunk.
        persistedOffset.set(new HashMap<>(firstRun.get(IncrementalSnapshotRecords.indexOf(firstRun, "restart_rows", 3)).sourceOffset()));

        // --- Run 2 continues after row 3, and reads the table to its end. ---
        LogInterceptor pipeline = new LogInterceptor("io.debezium.pipeline");
        String finished = "incremental snapshotting of table 'snapshotrestart_testdb.public.restart_rows' finished";
        task2 = new CockroachDBConnectorTask();
        task2.initialize(contextReturning(persistedOffset));
        startTask(task2, config);
        List<SourceRecord> secondRun = new ArrayList<>();
        for (int i = 0; i < 60 && !pipeline.containsMessage(finished); i++) {
            secondRun.addAll(poll(task2));
            Thread.sleep(1000);
        }
        // The rows of the last chunk are emitted before the query that finds no more rows.
        for (int i = 0; i < 3; i++) {
            secondRun.addAll(poll(task2));
            Thread.sleep(1000);
        }

        assertThat(IncrementalSnapshotRecords.ids(secondRun, "restart_rows")).as("Rows of the snapshot after the restart")
                .containsExactlyElementsOf(LongStream.rangeClosed(4, rows).boxed().toList());
        assertThat(pipeline.containsMessage(finished)).as("The snapshot has read the table to its end").isTrue();
        assertThat(pipeline.containsMessage("skipping and continuing streaming")).as("The snapshot has skipped the table").isFalse();
    }

    /**
     * An incremental snapshot continues when the changefeed that a restart creates fails at its cursor and a
     * changefeed with an initial scan takes its place (debezium/dbz#3262). The snapshot reads its next chunk when
     * the connector starts. The changefeed that fails delivers nothing, and the scan of the one that replaces it
     * starts later than that read: the signals of the chunk are rows of the scan and no changes, so the window
     * of the chunk would never close, and the snapshot would read no row after it.
     */
    @Test
    public void shouldContinueAnIncrementalSnapshotWhenAScanReplacesTheChangefeedOfTheRestart() throws Exception {
        final int rows = 12;
        String database = "snapshotrescan_testdb";
        String table = database + ".public.rescan_rows";
        Map<String, String> config = baseConfig(kafka.getBootstrapServers().replaceFirst("^PLAINTEXT://", ""));
        config.put("name", "snapshotrescan-test");
        config.put("database.server.name", "snapshotrescan-test");
        config.put("topic.prefix", "snapshotrescan-test");
        config.put("database.dbname", database);
        config.put("snapshot.mode", "when_needed");
        config.put("heartbeat.interval.ms", "1000");
        config.put("table.include.list", "public.rescan_signal,public.rescan_rows");
        config.put("signal.data.collection", database + ".public.rescan_signal");
        config.put("incremental.snapshot.chunk.size", "2");
        config.put("cockroachdb.changefeed.enriched.properties", "source,schema");

        String adminUrl = cockroachdb.getJdbcUrl().replace("/postgres", "/defaultdb");
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("CREATE DATABASE IF NOT EXISTS " + database);
            stmt.execute("CREATE TABLE " + table + " (id INT8 PRIMARY KEY, name STRING NOT NULL)");
            stmt.execute("INSERT INTO " + table + " SELECT i, 'name-' || i::STRING FROM generate_series(1, " + rows + ") AS g(i)");
            stmt.execute("CREATE TABLE " + database + ".public.rescan_signal (id STRING PRIMARY KEY, type STRING NOT NULL, data STRING)");
        }
        AtomicReference<Map<String, Object>> persistedOffset = new AtomicReference<>(null);

        // --- Run 1 starts the snapshot after a resolved timestamp, and stops after the record of row 3. ---
        task1 = new CockroachDBConnectorTask();
        task1.initialize(contextReturning(persistedOffset));
        startTask(task1, config);
        List<SourceRecord> firstRun = new ArrayList<>();
        for (int i = 0; i < 120 && firstRun.stream().noneMatch(record -> hasResolvedCursor(record.sourceOffset())); i++) {
            firstRun.addAll(poll(task1));
            Thread.sleep(1000);
        }
        assertThat(firstRun).as("Run 1 should emit a record with a resolved timestamp in its offsets")
                .anyMatch(record -> hasResolvedCursor(record.sourceOffset()));
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("INSERT INTO " + database + ".public.rescan_signal VALUES ('snapshot-1', 'execute-snapshot', "
                    + "'{\"data-collections\": [\"" + table + "\"], \"type\": \"incremental\"}')");
        }
        for (int i = 0; i < 120 && IncrementalSnapshotRecords.ids(firstRun, "rescan_rows").size() < 3; i++) {
            firstRun.addAll(poll(task1));
            Thread.sleep(1000);
        }
        assertThat(IncrementalSnapshotRecords.ids(firstRun, "rescan_rows")).as("Rows of the snapshot in run 1").startsWith(1L, 2L, 3L);
        task1.stop();
        task1 = null;
        persistedOffset.set(new HashMap<>(firstRun.get(IncrementalSnapshotRecords.indexOf(firstRun, "rescan_rows", 3)).sourceOffset()));
        assertThat(hasResolvedCursor(persistedOffset.get())).as("The offsets of the record of row 3 should have a resolved timestamp").isTrue();

        // --- CockroachDB drops the changes since the stored cursor. ---
        List<String> changes = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            changes.add("UPDATE " + table + " SET name = 'version " + i + "' WHERE id = 1");
        }
        letTheStoredCursorExpire(config.get("topic.prefix"), table, String.valueOf(persistedOffset.get().get("offset.cursor")), changes);

        // --- Run 2: the changefeed at the stored cursor fails, a scan takes its place, and the snapshot goes on. ---
        LogInterceptor pipeline = new LogInterceptor("io.debezium.pipeline");
        LogInterceptor snapshot = new LogInterceptor(CockroachDBSignalBasedIncrementalSnapshotChangeEventSource.class);
        String finished = "incremental snapshotting of table '" + table + "' finished";
        task2 = new CockroachDBConnectorTask();
        task2.initialize(contextReturning(persistedOffset));
        startTask(task2, config);
        List<SourceRecord> secondRun = new ArrayList<>();
        for (int i = 0; i < 180 && !pipeline.containsMessage(finished); i++) {
            secondRun.addAll(poll(task2));
            Thread.sleep(1000);
        }
        // The rows of the last chunk are emitted before the query that finds no more rows.
        for (int i = 0; i < 3; i++) {
            secondRun.addAll(poll(task2));
            Thread.sleep(1000);
        }

        assertThat(pipeline.containsMessage(finished)).as("The snapshot has read the table to its end").isTrue();
        assertThat(snapshot.containsMessage("The connector has started a changefeed that does not start at a cursor of the offsets"))
                .as("The snapshot has read the chunk again that it had read before the scan").isTrue();
        assertThat(pipeline.containsMessage("skipping and continuing streaming")).as("The snapshot has skipped the table").isFalse();
        // The connector reads the resolved timestamp of one topic and the rows of the scan in another topic in
        // no fixed order. Rows of the scan that arrive after the snapshot has read the rows 4 and 5 again take
        // the place of these two rows of the snapshot.
        List<Long> ofTheSnapshot = IncrementalSnapshotRecords.ids(secondRun, "rescan_rows");
        assertThat(ofTheSnapshot).as("Rows of the snapshot after the restart").doesNotHaveDuplicates()
                .isSubsetOf(LongStream.rangeClosed(4, rows).boxed().toList())
                .endsWith(LongStream.rangeClosed(6, rows).boxed().toArray(Long[]::new));
        Set<Long> withARecord = new HashSet<>(ofTheSnapshot);
        secondRun.stream()
                .filter(record -> record.topic().endsWith(".rescan_rows") && record.value() instanceof Struct value && value.getStruct("after") != null)
                .forEach(record -> withARecord.add(((Struct) record.value()).getStruct("after").getInt64("id")));
        assertThat(withARecord).as("Rows with a record after the restart").containsAll(LongStream.rangeClosed(4, rows).boxed().toList());
    }

    @Test
    public void shouldStopWhenCockroachDbNoLongerHasTheChangesSinceTheStoredCursor() throws Exception {
        Map<String, String> config = expiredCursorConfig("expired-cursor-test", "expired_cursor_testdb", "initial");
        AtomicReference<Map<String, Object>> persistedOffset = runUntilTheStoredCursorExpires(config, "expired_cursor_testdb");

        task2 = new CockroachDBConnectorTask();
        task2.initialize(contextReturning(persistedOffset));
        startTask(task2, config);

        // CockroachDB accepts a changefeed into a sink at such a cursor and fails its job afterwards. Without a
        // look at the job nothing would arrive, and nothing would say so.
        assertThatThrownBy(() -> pollOperations(task2, new HashMap<>(), persistedOffset, 90, () -> false))
                .isInstanceOf(ConnectException.class)
                .isNotInstanceOf(RetriableException.class)
                .satisfies(failure -> assertThat(messagesOf(failure)).contains("GC threshold", "when_needed"));
    }

    @Test
    public void shouldScanAgainWhenTheStoredCursorExpiredAndTheSnapshotModeAllowsIt() throws Exception {
        Map<String, String> config = expiredCursorConfig("expired-rescan-test", "expired_rescan_testdb", "when_needed");
        AtomicReference<Map<String, Object>> persistedOffset = runUntilTheStoredCursorExpires(config, "expired_rescan_testdb");

        task2 = new CockroachDBConnectorTask();
        task2.initialize(contextReturning(persistedOffset));
        startTask(task2, config);

        Map<String, String> operations = new HashMap<>();
        pollOperations(task2, operations, persistedOffset, 90, () -> operations.containsKey("expired_orders#2"));
        LOGGER.info("Run 2 emitted: {}", operations);
        assertThat(operations).as("row that is in the table now").containsEntry("expired_orders#2", "r, snapshot=true");
    }

    private Map<String, String> expiredCursorConfig(String name, String database, String snapshotMode) {
        Map<String, String> config = baseConfig(kafka.getBootstrapServers().replaceFirst("^PLAINTEXT://", ""));
        config.put("name", name);
        config.put("database.server.name", name);
        config.put("topic.prefix", name);
        config.put("database.dbname", database);
        config.put("snapshot.mode", snapshotMode);
        config.put("heartbeat.interval.ms", "1000");
        config.put("table.include.list", "public.expired_orders");
        return config;
    }

    /**
     * Runs the connector until it has stored a resolved timestamp, stops it, and lets the garbage collection
     * of CockroachDB pass that timestamp. A running changefeed protects its changes from the garbage
     * collection, so the changefeed of the run is canceled first.
     */
    private AtomicReference<Map<String, Object>> runUntilTheStoredCursorExpires(Map<String, String> config, String database) throws Exception {
        String adminUrl = cockroachdb.getJdbcUrl().replace("/postgres", "/defaultdb");
        String table = database + ".public.expired_orders";
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            stmt.execute("CREATE DATABASE IF NOT EXISTS " + database);
            stmt.execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, name STRING)");
            stmt.execute("INSERT INTO " + table + " VALUES (1, 'before the first run')");
        }
        AtomicReference<Map<String, Object>> persistedOffset = new AtomicReference<>(null);

        task1 = new CockroachDBConnectorTask();
        task1.initialize(contextReturning(persistedOffset));
        startTask(task1, config);
        Map<String, String> firstRun = new HashMap<>();
        pollOperations(task1, firstRun, persistedOffset, 120, () -> firstRun.containsKey("expired_orders#1") && hasResolvedCursor(persistedOffset.get()));
        assertThat(firstRun).as("Run 1 should emit the row of its table").containsKey("expired_orders#1");
        assertThat(hasResolvedCursor(persistedOffset.get())).as("Run 1 should leave an offset with a resolved timestamp").isTrue();
        task1.stop();
        task1 = null;

        List<String> changes = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            changes.add("UPDATE " + table + " SET name = 'version " + i + "' WHERE id = 1");
        }
        changes.add("DELETE FROM " + table + " WHERE id = 1");
        changes.add("INSERT INTO " + table + " VALUES (2, 'after the stored cursor')");
        letTheStoredCursorExpire(config.get("topic.prefix"), table, String.valueOf(persistedOffset.get().get("offset.cursor")), changes);
        return persistedOffset;
    }

    /**
     * Lets the garbage collection of CockroachDB pass the stored cursor for a table. A running changefeed
     * protects its changes from the garbage collection, so the changefeed with the topic prefix is canceled
     * first. The changes leave versions of rows that the garbage collection removes.
     */
    private void letTheStoredCursorExpire(String topicPrefix, String table, String storedCursor, List<String> changes) throws Exception {
        String adminUrl = cockroachdb.getJdbcUrl().replace("/postgres", "/defaultdb");
        try (Connection db = DriverManager.getConnection(adminUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = db.createStatement()) {
            String job;
            try (var rs = stmt.executeQuery("SELECT job_id::STRING FROM [SHOW CHANGEFEED JOBS] WHERE status = 'running' "
                    + "AND description LIKE '%topic_prefix=" + topicPrefix + ".''%'")) {
                assertThat(rs.next()).as("changefeed of run 1").isTrue();
                job = rs.getString(1);
            }
            // A canceled job gives up its protection once CockroachDB has adopted it again, which it does
            // every 30 seconds by default.
            stmt.execute("SET CLUSTER SETTING jobs.registry.interval.adopt = '1s'");
            stmt.execute("SET CLUSTER SETTING jobs.registry.interval.cancel = '1s'");
            stmt.execute("CANCEL JOB " + job);
            waitForJobStatus(stmt, job, "reverting", "canceled");

            stmt.execute("ALTER TABLE " + table + " CONFIGURE ZONE USING gc.ttlseconds = 1");
            for (String change : changes) {
                stmt.execute(change);
            }
            try {
                // Later versions ask for this before they run the function below.
                stmt.execute("SET allow_unsafe_internals = true");
            }
            catch (SQLException e) {
                LOGGER.debug("This version has no allow_unsafe_internals setting: {}", e.getMessage());
            }
            boolean expired = false;
            for (int i = 0; i < 90 && !expired; i++) {
                Thread.sleep(2000);
                stmt.execute("SELECT crdb_internal.kv_enqueue_replica(range_id, 'mvccGC', true) FROM [SHOW RANGES FROM TABLE " + table + "]");
                try (var rs = stmt.executeQuery("SELECT count(*) FROM " + table + " AS OF SYSTEM TIME '" + storedCursor + "'")) {
                    rs.next();
                }
                catch (SQLException e) {
                    expired = e.getMessage().contains("GC threshold");
                }
            }
            // The scan of a new changefeed must not run into the garbage collection as well, and the other
            // tests get the cluster as they expect it.
            stmt.execute("ALTER TABLE " + table + " CONFIGURE ZONE USING gc.ttlseconds = 14400");
            stmt.execute("RESET CLUSTER SETTING jobs.registry.interval.adopt");
            stmt.execute("RESET CLUSTER SETTING jobs.registry.interval.cancel");
            assertThat(expired).as("The garbage collection should pass the stored cursor " + storedCursor).isTrue();
        }
    }

    private static String messagesOf(Throwable failure) {
        StringBuilder messages = new StringBuilder();
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            messages.append(cause.getMessage()).append('\n');
        }
        return messages.toString();
    }

    private static void waitForJobStatus(Statement stmt, String jobId, String... expected) throws Exception {
        String status = null;
        for (int i = 0; i < 120; i++) {
            try (var rs = stmt.executeQuery("SELECT status FROM [SHOW CHANGEFEED JOB " + jobId + "]")) {
                status = rs.next() ? rs.getString(1) : null;
            }
            if (List.of(expected).contains(status)) {
                return;
            }
            Thread.sleep(500);
        }
        throw new AssertionError("Changefeed job " + jobId + " is '" + status + "', expected one of " + List.of(expected));
    }

    private static boolean hasResolvedCursor(Map<String, ?> offset) {
        return offset != null && String.valueOf(offset.get("offset.cursor")).matches("\\d+\\.\\d+");
    }

    /**
     * Polls the task until the condition holds, and collects the operation and the snapshot marker of the
     * first event of every row. The offset of the last record is kept in {@code persistedOffset}, as Kafka
     * Connect would store it.
     */
    private static void pollOperations(CockroachDBConnectorTask task, Map<String, String> operations,
                                       AtomicReference<Map<String, Object>> persistedOffset, int attempts, BooleanSupplier done)
            throws InterruptedException {
        for (int i = 0; i < attempts && !done.getAsBoolean(); i++) {
            for (SourceRecord r : poll(task)) {
                if (r.sourceOffset() != null) {
                    persistedOffset.set(new HashMap<>(r.sourceOffset()));
                }
                if (r.value() instanceof Struct value && value.schema().field("op") != null && r.key() instanceof Struct key) {
                    // CockroachDB can deliver an event again, so the first event of a row is the one that counts.
                    // The snapshot marker is left out of the source block of a record that is not a snapshot record.
                    final String snapshot = value.getStruct("source").getString("snapshot");
                    operations.putIfAbsent(r.topic().substring(r.topic().lastIndexOf('.') + 1) + "#" + key.get("id"),
                            value.getString("op") + ", snapshot=" + (snapshot == null ? "false" : snapshot));
                }
            }
            Thread.sleep(1000);
        }
    }

    /**
     * Polls the task until the condition holds, and collects the operations of every row in the order of
     * their events. The offset of the last record of the given table is kept in {@code offsetOfTable}.
     */
    private static void pollEveryOperation(CockroachDBConnectorTask task, Map<String, List<String>> operations, String table,
                                           AtomicReference<Map<String, Object>> offsetOfTable, int attempts, BooleanSupplier done)
            throws InterruptedException {
        for (int i = 0; i < attempts && !done.getAsBoolean(); i++) {
            for (SourceRecord r : poll(task)) {
                if (r.value() instanceof Struct value && value.schema().field("op") != null && r.key() instanceof Struct key) {
                    final String tableOfRecord = r.topic().substring(r.topic().lastIndexOf('.') + 1);
                    operations.computeIfAbsent(tableOfRecord + "#" + key.get("id"), row -> new ArrayList<>()).add(value.getString("op"));
                    if (table.equals(tableOfRecord) && r.sourceOffset() != null) {
                        offsetOfTable.set(new HashMap<>(r.sourceOffset()));
                    }
                }
            }
            Thread.sleep(1000);
        }
    }

    private Map<String, String> baseConfig(String hostBootstrap) {
        Map<String, String> config = new HashMap<>();
        config.put("name", "restartresume-test");
        config.put("connector.class", "io.debezium.connector.cockroachdb.CockroachDBConnector");
        config.put("database.hostname", cockroachdb.getHost());
        config.put("database.port", String.valueOf(cockroachdb.getMappedPort(26257)));
        config.put("database.user", cockroachdb.getUsername());
        config.put("database.password", cockroachdb.getPassword());
        config.put("database.dbname", DATABASE_NAME);
        config.put("database.sslmode", "disable");
        config.put("database.server.name", "restartresume-test");
        config.put("topic.prefix", "restartresume-test");
        config.put("cockroachdb.changefeed.sink.type", "kafka");
        config.put("cockroachdb.changefeed.sink.uri", "kafka://kafka:19092");
        config.put("cockroachdb.changefeed.kafka.bootstrap.servers", hostBootstrap);
        config.put("cockroachdb.changefeed.resolved.interval", "5s");
        config.put("cockroachdb.changefeed.kafka.auto.offset.reset", "earliest");
        config.put("cockroachdb.changefeed.kafka.poll.timeout.ms", "1000");
        config.put("snapshot.mode", "no_data");
        config.put("offset.storage", "org.apache.kafka.connect.storage.MemoryOffsetBackingStore");
        return config;
    }

    private void startTask(CockroachDBConnectorTask task, Map<String, String> config) throws Exception {
        AtomicReference<Throwable> taskError = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(1);
        Thread t = new Thread(() -> {
            try {
                task.start(config);
                started.countDown();
            }
            catch (Throwable e) {
                taskError.set(e);
                started.countDown();
                LOGGER.error("Task start failed: {}", e.getMessage(), e);
            }
        });
        t.setDaemon(true);
        t.start();
        assertThat(started.await(30, TimeUnit.SECONDS)).as("Task should start within 30 seconds").isTrue();
        assertThat(taskError.get()).as("Task should start without error").isNull();
    }

    private static List<SourceRecord> poll(CockroachDBConnectorTask task) {
        try {
            List<SourceRecord> r = task.poll();
            return r != null ? r : List.of();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return List.of();
        }
    }

    private static Integer createdId(SourceRecord record) {
        if (record.value() instanceof Struct value && value.schema().field("after") != null) {
            Struct after = value.getStruct("after");
            if (after != null && after.schema().field("id") != null && after.get("id") != null) {
                return ((Number) after.get("id")).intValue();
            }
        }
        return null;
    }

    private void waitForRunningChangefeed(int maxSeconds) throws Exception {
        for (int i = 0; i < maxSeconds; i++) {
            try (Statement stmt = connection.createStatement();
                    var rs = stmt.executeQuery(
                            "SELECT count(*) FROM [SHOW CHANGEFEED JOBS] WHERE status = 'running' AND description LIKE '%" + TABLE_NAME + "%'")) {
                if (rs.next() && rs.getInt(1) > 0) {
                    return;
                }
            }
            Thread.sleep(1000);
        }
        throw new IllegalStateException("Connector did not start a running changefeed within " + maxSeconds + "s");
    }

    private SourceTaskContext contextReturning(AtomicReference<Map<String, Object>> persistedOffset) {
        return new SourceTaskContext() {
            @Override
            public Map<String, String> configs() {
                return new HashMap<>();
            }

            @Override
            public OffsetStorageReader offsetStorageReader() {
                return new OffsetStorageReader() {
                    @Override
                    public <T> Map<String, Object> offset(Map<String, T> partition) {
                        return persistedOffset.get();
                    }

                    @Override
                    public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
                        Map<Map<String, T>, Map<String, Object>> result = new HashMap<>();
                        Map<String, Object> off = persistedOffset.get();
                        if (off != null) {
                            for (Map<String, T> p : partitions) {
                                result.put(p, off);
                            }
                        }
                        return result;
                    }
                };
            }

            @Override
            public PluginMetrics pluginMetrics() {
                return null;
            }
        };
    }
}
