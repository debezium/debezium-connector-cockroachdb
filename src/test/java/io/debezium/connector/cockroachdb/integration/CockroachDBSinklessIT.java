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
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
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
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import io.debezium.connector.cockroachdb.CockroachDBConnectorTask;
import io.debezium.connector.cockroachdb.CockroachDBOffsetContext;
import io.debezium.connector.cockroachdb.CockroachDBSignalBasedIncrementalSnapshotChangeEventSource;
import io.debezium.connector.common.BaseSourceTask;
import io.debezium.junit.logging.LogInterceptor;

import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

/**
 * End-to-end integration test for the connector's <b>sinkless</b> changefeed delivery mode
 * ({@code cockroachdb.changefeed.sink.type=sinkless}).
 *
 * <p>Unlike the kafka mode, a sinkless (core) changefeed streams change events back over the
 * connector's own SQL connection, so there is <b>no intermediate Kafka</b> at all. This test
 * therefore starts only CockroachDB (no Kafka container), runs the connector task in sinkless
 * mode with <b>no sink URI</b>, produces DML, and asserts Debezium {@link SourceRecord}s come out
 * of {@code poll()}. It is the key validation that pgjdbc streams the never-ending sinkless
 * result set rather than buffering it.</p>
 *
 * @author Virag Tripathi
 */
@Testcontainers
public class CockroachDBSinklessIT {

    private static final Logger LOGGER = LoggerFactory.getLogger(CockroachDBSinklessIT.class);

    private static final String DATABASE_NAME = "sinkless_testdb";
    private static final String TABLE_NAME = "sinkless_orders";

    @Container
    private static final CockroachContainer cockroachdb = new CockroachContainer(CockroachDBTestImage.NAME);

    private Connection connection;
    private CockroachDBConnectorTask task;
    /** The offset that the task finds when it starts. A test that restarts the connector sets it. */
    private final AtomicReference<Map<String, Object>> storedOffset = new AtomicReference<>(null);

    @BeforeEach
    public void setUp() throws Exception {
        cockroachdb.start();

        String defaultJdbcUrl = cockroachdb.getJdbcUrl().replace("/postgres", "/defaultdb");
        try (Connection defaultConn = DriverManager.getConnection(
                defaultJdbcUrl, cockroachdb.getUsername(), cockroachdb.getPassword())) {
            try (Statement stmt = defaultConn.createStatement()) {
                stmt.execute("CREATE DATABASE IF NOT EXISTS " + DATABASE_NAME);
            }
        }

        String testJdbcUrl = cockroachdb.getJdbcUrl().replace("/postgres", "/" + DATABASE_NAME);
        connection = DriverManager.getConnection(testJdbcUrl, cockroachdb.getUsername(), cockroachdb.getPassword());

        try (Statement stmt = connection.createStatement()) {
            stmt.execute("SET CLUSTER SETTING kv.rangefeed.enabled = true");
            stmt.execute("CREATE TABLE IF NOT EXISTS " + TABLE_NAME + " ("
                    + "id INT PRIMARY KEY, "
                    + "customer_name STRING NOT NULL, "
                    + "amount DECIMAL(10,2), "
                    + "status STRING DEFAULT 'PENDING'"
                    + ")");
        }
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (task != null) {
            try {
                task.stop();
            }
            catch (Exception e) {
                LOGGER.warn("Error stopping task: {}", e.getMessage());
            }
        }
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
    }

    @Test
    public void shouldStreamSinklessChangefeedOverSqlWithoutKafka() throws Exception {
        Map<String, String> config = sinklessConfig();

        // Seed rows BEFORE starting the connector so the initial scan captures them with no race.
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("INSERT INTO " + TABLE_NAME + " VALUES (1, 'Alice', 100.00, 'PENDING')");
            stmt.execute("INSERT INTO " + TABLE_NAME + " VALUES (2, 'Bob', 200.50, 'PROCESSING')");
        }
        LOGGER.info("Seeded 2 rows before connector start (captured by initial_scan)");

        startTask(config);

        // Phase 1: the initial scan streams the two seeded rows as reads (op='r'). Receiving them
        // proves the sinkless changefeed streams over SQL AND that the changefeed is now live, with
        // no reliance on a racy external readiness signal.
        List<SourceRecord> allRecords = new ArrayList<>();
        long initialReads = pollUntil(allRecords, 60,
                () -> countOp(allRecords, "r") >= 2);
        LOGGER.info("Initial scan delivered {} read (op='r') records over the sinkless stream", initialReads);
        assertThat(countOp(allRecords, "r"))
                .as("Sinkless initial scan should deliver the 2 seeded rows as op='r' reads")
                .isGreaterThanOrEqualTo(2L);

        // Phase 2: the changefeed is confirmed live, so DML produced now is captured deterministically
        // (no cursor race). This exercises the long-lived streaming cursor that the EOF fix enables.
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("INSERT INTO " + TABLE_NAME + " VALUES (3, 'Carol', 320.00, 'NEW')");
            stmt.execute("UPDATE " + TABLE_NAME + " SET status = 'COMPLETED' WHERE id = 1");
            stmt.execute("DELETE FROM " + TABLE_NAME + " WHERE id = 2");
        }
        LOGGER.info("Produced live DML after the changefeed was confirmed streaming");

        pollUntil(allRecords, 60, () -> countOp(allRecords, "c") >= 1);
        LOGGER.info("Sinkless test collected {} total SourceRecords", allRecords.size());

        for (SourceRecord record : allRecords) {
            assertThat(record.topic()).isNotNull();
            assertThat(record.sourcePartition()).isNotNull();
            assertThat(record.sourceOffset()).isNotNull();
        }

        // The live INSERT must arrive as a create (op='c'), proving the unbounded cursor keeps
        // streaming changes after the initial scan rather than stalling or being torn down.
        assertThat(countOp(allRecords, "c"))
                .as("Connector should deliver the live create (op='c') event over the sinkless stream")
                .isGreaterThanOrEqualTo(1L);
    }

    @Test
    public void shouldEmitRowsInsertedRightAfterTheInitialScanAsCreates() throws Exception {
        // CockroachDB v26.4 sends the first resolved timestamp of a changefeed over several tables only
        // with its first checkpoint, about 30 seconds after the scan. A row inserted in between must be
        // a create, not a snapshot read.
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TABLE IF NOT EXISTS sinkless_items (id INT PRIMARY KEY, name STRING NOT NULL)");
            stmt.execute("CREATE TABLE IF NOT EXISTS sinkless_parts (id INT PRIMARY KEY, name STRING NOT NULL)");
            stmt.execute("UPSERT INTO sinkless_items VALUES (1, 'scanned')");
            stmt.execute("UPSERT INTO sinkless_parts VALUES (1, 'scanned')");
        }

        final Map<String, String> config = sinklessConfig();
        config.put("table.include.list", "public.sinkless_items,public.sinkless_parts");
        startTask(config);

        final List<SourceRecord> allRecords = new ArrayList<>();
        pollUntil(allRecords, 60, () -> countOp(allRecords, "r") >= 2);
        assertThat(countOp(allRecords, "r")).as("The initial scan should deliver the row of each table").isGreaterThanOrEqualTo(2L);

        try (Statement stmt = connection.createStatement()) {
            stmt.execute("INSERT INTO sinkless_items VALUES (2, 'inserted')");
        }

        pollUntil(allRecords, 60, () -> allRecords.stream().anyMatch(CockroachDBSinklessIT::isInsertedItem));
        final SourceRecord inserted = allRecords.stream().filter(CockroachDBSinklessIT::isInsertedItem).findFirst().orElse(null);
        assertThat(inserted).as("Should receive the inserted row").isNotNull();
        final Struct value = (Struct) inserted.value();
        assertThat(value.getString("op")).as("A row inserted after the scan is a create").isEqualTo("c");
        assertThat(value.getStruct("source").getString("snapshot")).as("A create is not a snapshot record").isIn(null, "false");
    }

    @Test
    public void shouldRefuseToStartWithoutTheSourceBlock() throws Exception {
        // A sinkless changefeed sends the events of all tables in one stream, and the table of an event is in
        // its source block. Without the block the connector could not process any event.
        Map<String, String> config = sinklessConfig();
        config.put("cockroachdb.changefeed.enriched.properties", "schema");

        task = new CockroachDBConnectorTask();
        task.initialize(createMockContext());
        final var taskLogger = ((LoggerContext) LoggerFactory.getILoggerFactory()).getLogger(BaseSourceTask.class);
        final ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        taskLogger.addAppender(log);
        try {
            assertThatThrownBy(() -> task.start(config)).isInstanceOf(ConnectException.class);
            assertThat(log.list).anyMatch(event -> event.getFormattedMessage().contains("Must include 'source' for a sinkless changefeed"));
        }
        finally {
            taskLogger.detachAppender(log);
        }
    }

    @Test
    public void shouldStopWhenATableWasCreatedAfterTheStoredCursor() throws Exception {
        Map<String, String> config = sinklessConfig();
        config.put("heartbeat.interval.ms", "1000");
        // A table of its own: the tests of this class share the database.
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TABLE sinkless_before_restart (id INT PRIMARY KEY, name STRING)");
            stmt.execute("INSERT INTO sinkless_before_restart VALUES (1, 'Alice')");
        }

        // --- Run 1 stores a resolved timestamp. ---
        startTask(config);
        List<SourceRecord> firstRun = new ArrayList<>();
        pollUntil(firstRun, 120, () -> countOp(firstRun, "r") >= 1 && hasResolvedCursor(firstRun));
        assertThat(hasResolvedCursor(firstRun)).as("Run 1 should leave an offset with a resolved timestamp").isTrue();
        storedOffset.set(new HashMap<>(firstRun.get(firstRun.size() - 1).sourceOffset()));
        task.stop();

        // --- A table is created while the connector is stopped. The connector captures every table. ---
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TABLE sinkless_created_later (id INT PRIMARY KEY, name STRING)");
        }

        // --- Run 2: CockroachDB rejects the stored cursor for the new table, and for a sinkless changefeed
        // that means for the one statement that covers all tables. No retry can fix that. ---
        task = new CockroachDBConnectorTask();
        task.initialize(createMockContext());
        task.start(config);
        Throwable failure = null;
        for (int i = 0; i < 60 && failure == null; i++) {
            try {
                task.poll();
                Thread.sleep(1000);
            }
            catch (ConnectException e) {
                failure = e;
            }
        }
        assertThat(failure).as("Task should stop").isInstanceOf(ConnectException.class).isNotInstanceOf(RetriableException.class);
        assertThat(failure.getCause()).hasMessageContaining("sinkless_created_later] did not exist at the stored cursor");
    }

    private static boolean hasResolvedCursor(List<SourceRecord> records) {
        return !records.isEmpty()
                && String.valueOf(records.get(records.size() - 1).sourceOffset().get("offset.cursor")).matches("\\d+\\.\\d+");
    }

    @Test
    public void shouldStreamWhenTheSessionDefaultsToReadCommitted() throws Exception {
        // CockroachDB evaluates cluster_logical_timestamp(), which gives the changefeed its cursor, only in a
        // SERIALIZABLE transaction. The streaming connection has auto-commit disabled. Role defaults do not
        // apply to root, so the connector gets a user of its own.
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE USER IF NOT EXISTS read_committed_connector");
            stmt.execute("GRANT admin TO read_committed_connector");
            stmt.execute("ALTER ROLE read_committed_connector SET default_transaction_isolation = 'read committed'");
            stmt.execute("CREATE TABLE IF NOT EXISTS sinkless_read_committed (id INT PRIMARY KEY, name STRING NOT NULL)");
            stmt.execute("UPSERT INTO sinkless_read_committed VALUES (1, 'scanned')");
        }
        String url = cockroachdb.getJdbcUrl().replace("/postgres", "/" + DATABASE_NAME);
        try (Connection session = DriverManager.getConnection(url, "read_committed_connector", "");
                Statement stmt = session.createStatement();
                ResultSet rs = stmt.executeQuery("SHOW transaction_isolation")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).as("A session of the connector's user should default to READ COMMITTED").isEqualTo("read committed");
        }

        final Map<String, String> config = sinklessConfig();
        config.put("database.user", "read_committed_connector");
        config.put("database.password", "");
        config.put("table.include.list", "public.sinkless_read_committed");
        startTask(config);

        final List<SourceRecord> allRecords = new ArrayList<>();
        pollUntil(allRecords, 60, () -> countOp(allRecords, "r") >= 1);
        assertThat(countOp(allRecords, "r")).as("The initial scan should deliver the row").isGreaterThanOrEqualTo(1L);

        try (Statement stmt = connection.createStatement()) {
            stmt.execute("INSERT INTO sinkless_read_committed VALUES (2, 'inserted')");
        }

        pollUntil(allRecords, 60, () -> countOp(allRecords, "c") >= 1);
        assertThat(countOp(allRecords, "c")).as("The inserted row should arrive as a create").isGreaterThanOrEqualTo(1L);
    }

    @Test
    public void shouldStreamWhenTheSessionWritesBytesAsBase64() throws Exception {
        // The changefeed returns the key and the value of an event as BYTES, in the form of the session
        // (debezium/dbz#3255).
        // Role defaults do not apply to root, so the connector gets a user of its own.
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE USER IF NOT EXISTS base64_connector");
            stmt.execute("GRANT admin TO base64_connector");
            stmt.execute("ALTER ROLE base64_connector SET bytea_output = 'base64'");
            stmt.execute("CREATE TABLE IF NOT EXISTS sinkless_base64 (id INT PRIMARY KEY, name STRING NOT NULL)");
            stmt.execute("UPSERT INTO sinkless_base64 VALUES (1, 'scanned')");
        }
        String url = cockroachdb.getJdbcUrl().replace("/postgres", "/" + DATABASE_NAME);
        try (Connection session = DriverManager.getConnection(url, "base64_connector", "");
                Statement stmt = session.createStatement();
                ResultSet rs = stmt.executeQuery("SHOW bytea_output")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).as("A session of the connector's user should write BYTES as base64").isEqualTo("base64");
        }

        final Map<String, String> config = sinklessConfig();
        config.put("database.user", "base64_connector");
        config.put("database.password", "");
        config.put("table.include.list", "public.sinkless_base64");
        startTask(config);

        final List<SourceRecord> allRecords = new ArrayList<>();
        pollUntil(allRecords, 60, () -> countOp(allRecords, "r") >= 1);
        assertThat(countOp(allRecords, "r")).as("The initial scan should deliver the row").isGreaterThanOrEqualTo(1L);

        try (Statement stmt = connection.createStatement()) {
            stmt.execute("INSERT INTO sinkless_base64 VALUES (2, 'inserted')");
        }

        pollUntil(allRecords, 60, () -> countOp(allRecords, "c") >= 1);
        assertThat(countOp(allRecords, "c")).as("The inserted row should arrive as a create").isGreaterThanOrEqualTo(1L);
    }

    /**
     * CockroachDB orders the events of one row and not the events of different rows. The signals of an
     * incremental snapshot are rows of another table than the one that the snapshot reads, so a change of a
     * row can arrive before the signal that opens the window of its chunk, and the signal that closes a window
     * can arrive before the one that opens it: after a schema change of a table of the changefeed, CockroachDB
     * sends the events since that change in the order of their keys (debezium/dbz#3260).
     * A row that the snapshot read before a change of the row must not be emitted after that change. A row
     * that it read before the table lost a column has to have its values
     * (debezium/dbz#3259).
     */
    @Test
    public void shouldNotEmitARowOfAnIncrementalSnapshotAfterANewerChangeOfTheRow() throws Exception {
        // The table of the rows is the older one, so that its events come before the signals in the order of
        // the keys.
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TABLE sinkless_window_rows (id INT8 PRIMARY KEY, a STRING, b INT8 NOT NULL DEFAULT 0, c STRING)");
            stmt.execute("INSERT INTO sinkless_window_rows VALUES (1, 'a1', 11, 'c1'), (2, 'a2', 12, 'c2'), (3, 'a3', 13, 'c3'), "
                    + "(4, 'a4', 14, 'c4'), (5, 'a5', 15, 'c5'), (6, 'a6', 16, 'c6')");
            // The constraint makes the insert of a signal take a second, so that two seconds pass between the
            // queries of two chunks. Measured on v26.4.2: the changefeed can deliver the signal that closes a
            // window within milliseconds, the queries of the chunks then follow each other without a pause,
            // and in such a run the statement that drops the column ended only after the snapshot.
            stmt.execute("CREATE TABLE sinkless_window_signal (id STRING PRIMARY KEY, type STRING NOT NULL, data STRING, "
                    + "CONSTRAINT pause CHECK (pg_sleep(1.0)))");
        }
        final Map<String, String> config = sinklessConfig();
        config.put("table.include.list", "public.sinkless_window_signal,public.sinkless_window_rows");
        config.put("signal.data.collection", DATABASE_NAME + ".public.sinkless_window_signal");
        config.put("incremental.snapshot.chunk.size", "2");
        // The snapshot and the actions of its signals.
        final LogInterceptor logs = new LogInterceptor("io.debezium.pipeline");
        startTask(config);

        final List<SourceRecord> scanned = new ArrayList<>();
        pollUntil(scanned, 60, () -> countOp(scanned, "r") >= 6);
        assertThat(countOp(scanned, "r")).as("The initial scan should deliver every row").isGreaterThanOrEqualTo(6L);

        try (Statement stmt = connection.createStatement()) {
            // The condition makes a chunk query take a second for every row.
            stmt.execute("INSERT INTO sinkless_window_signal VALUES ('snapshot-1', 'execute-snapshot', '{\"data-collections\": [\"" + DATABASE_NAME
                    + ".public.sinkless_window_rows\"], \"type\": \"incremental\", \"additional-conditions\": [{\"data-collection\": \""
                    + DATABASE_NAME + ".public.sinkless_window_rows\", \"filter\": \"pg_sleep(1.0)\"}]}')");
            assertThat(aChunkQueryRuns(stmt)).as("The query of the first chunk runs").isTrue();
            // The statement waits for the query of the first chunk, which has the rows 1 and 2. Its end is a
            // schema change of the changefeed, and the snapshot has chunks to read after it.
            final long start = System.currentTimeMillis();
            stmt.execute("ALTER TABLE sinkless_window_rows DROP COLUMN b");
            LOGGER.info("The statement that drops the column took {} ms", System.currentTimeMillis() - start);
            assertThat(aChunkQueryRuns(stmt)).as("The query of a later chunk runs").isTrue();
            // A change that the query that is running does not see.
            stmt.execute("UPDATE sinkless_window_rows SET a = 'a3 new' WHERE id = 3");
        }

        final String finished = "incremental snapshotting of table '" + DATABASE_NAME + ".public.sinkless_window_rows' finished";
        final List<SourceRecord> records = new ArrayList<>();
        pollUntil(records, 120, () -> logs.containsMessage(finished));
        // The rows of the last chunk are emitted before the query that finds no more rows.
        pollUntil(records, 3, () -> false);

        assertThat(logs.containsMessage(finished)).as("The snapshot has read the table to its end").isTrue();
        assertThat(logs.containsMessage("skipping and continuing streaming")).as("The snapshot has skipped the table").isFalse();
        assertThat(logs.containsMessage("failed. Skipping it")).as("The snapshot has given up the table").isFalse();
        assertThat(logs.containsMessage("may not have been processed")).as("A signal of the snapshot has failed").isFalse();
        final Map<Long, Struct> lastOfRow = new HashMap<>();
        for (SourceRecord record : records) {
            if (!record.topic().endsWith(".sinkless_window_rows") || !(record.value() instanceof Struct) || ((Struct) record.value()).getStruct("after") == null) {
                continue;
            }
            final Struct after = ((Struct) record.value()).getStruct("after");
            final long id = after.getInt64("id");
            lastOfRow.put(id, after);
            assertThat(after.getString("c")).as("c of row %s in the record %s", id, record.value()).isEqualTo("c" + id);
        }
        assertThat(lastOfRow.keySet()).as("The rows that have a record since the start of the snapshot").containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L, 6L);
        lastOfRow.forEach((id, after) -> assertThat(after.getString("a")).as("a of row %s in its last record", id).isEqualTo(id == 3 ? "a3 new" : "a" + id));
    }

    /**
     * Waits for a session that runs a chunk query with the condition of the snapshot. Returns whether there
     * was one within half a minute.
     */
    private static boolean aChunkQueryRuns(Statement statement) throws Exception {
        // The statement that looks for the session has the text of the condition, too.
        final String sessions = "SELECT session_id FROM [SHOW CLUSTER SESSIONS] WHERE active_queries LIKE '%pg_sleep%' "
                + "AND active_queries LIKE '%LIMIT 2%' AND active_queries NOT LIKE '%SHOW CLUSTER SESSIONS%'";
        for (int i = 0; i < 600; i++) {
            try (ResultSet found = statement.executeQuery(sessions)) {
                if (found.next()) {
                    return true;
                }
            }
            Thread.sleep(50);
        }
        return false;
    }

    /**
     * An incremental snapshot continues after a restart of the connector, with the rows after the last row that
     * it had emitted (debezium/dbz#3262). The offsets that a start finds are the offsets of one record of the
     * run before it, as Kafka Connect stores them when the connector stops after that record.
     * <p>The cursor of the first restart is earlier than the signal of the snapshot, so CockroachDB delivers
     * the signal again. The signal must not add the table a second time.
     * <p>The second restart follows a stop before the snapshot has emitted a row since the first one. The
     * offsets of the records until then have to keep the last row of the snapshot.
     */
    @Test
    public void shouldContinueAnIncrementalSnapshotAfterARestart() throws Exception {
        final int rows = 12;
        final String table = "sinkless_restart_rows";
        final String signals = "sinkless_restart_signal";
        // A changefeed that starts at a cursor delivers the rows since the cursor in the order of their keys.
        // The signals that open and close the window of a chunk have ids that start with a UUID, so this
        // signal arrives before them after a restart, and its record comes before a row of the snapshot.
        final String signal = "0-snapshot";
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TABLE " + table + " (id INT8 PRIMARY KEY, name STRING NOT NULL)");
            stmt.execute("INSERT INTO " + table + " SELECT i, 'name-' || i::STRING FROM generate_series(1, " + rows + ") AS g(i)");
            stmt.execute("CREATE TABLE " + signals + " (id STRING PRIMARY KEY, type STRING NOT NULL, data STRING)");
        }
        final Map<String, String> config = sinklessConfig();
        config.put("table.include.list", "public." + signals + ",public." + table);
        config.put("signal.data.collection", DATABASE_NAME + ".public." + signals);
        config.put("incremental.snapshot.chunk.size", "2");
        // A heartbeat record has the offsets with the resolved timestamp of the initial scan.
        config.put("heartbeat.interval.ms", "1000");
        final LogInterceptor pipeline = new LogInterceptor("io.debezium.pipeline");

        // --- Run 1 starts the snapshot. ---
        startTask(config);
        final List<SourceRecord> firstRun = new ArrayList<>();
        pollUntil(firstRun, 120, () -> countOp(firstRun, "r") >= rows && hasResolvedCursor(firstRun));
        assertThat(hasResolvedCursor(firstRun)).as("Run 1 should have a resolved timestamp before the signal").isTrue();
        final BigDecimal signalAt;
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("INSERT INTO " + signals + " VALUES ('" + signal + "', 'execute-snapshot', '{\"data-collections\": [\"" + DATABASE_NAME
                    + ".public." + table + "\"], \"type\": \"incremental\"}')");
            try (ResultSet rs = stmt.executeQuery("SELECT crdb_internal_mvcc_timestamp::STRING FROM " + signals + " WHERE id = '" + signal + "'")) {
                assertThat(rs.next()).isTrue();
                signalAt = new BigDecimal(rs.getString(1));
            }
        }
        pollUntil(firstRun, 120, () -> IncrementalSnapshotRecords.ids(firstRun, table).size() >= 3);
        assertThat(IncrementalSnapshotRecords.ids(firstRun, table)).as("Rows of the snapshot in run 1").startsWith(1L, 2L, 3L);
        task.stop();

        // The connector has stopped after the record of row 3, which is the first row of the second chunk. No
        // resolved timestamp has arrived since the signal: the cursor is the one of the record of the signal.
        final Map<String, Object> afterRow3 = new HashMap<>(firstRun.get(IncrementalSnapshotRecords.indexOf(firstRun, table, 3)).sourceOffset());
        final SourceRecord recordOfSignal = firstRun.stream()
                .filter(record -> record.topic().endsWith("." + signals) && record.key() instanceof Struct
                        && signal.equals(((Struct) record.key()).getString("id")))
                .findFirst().orElseThrow(() -> new AssertionError("Run 1 should emit the record of the signal"));
        final String cursorOfSignal = String.valueOf(recordOfSignal.sourceOffset().get("offset.cursor"));
        assertThat(new BigDecimal(cursorOfSignal)).as("Cursor of the offsets when the signal arrived").isLessThan(signalAt);
        afterRow3.put("offset.cursor", cursorOfSignal);
        storedOffset.set(afterRow3);

        // --- Run 2 continues after row 3. CockroachDB delivers the signal again. ---
        final LogInterceptor snapshot = new LogInterceptor(CockroachDBSignalBasedIncrementalSnapshotChangeEventSource.class);
        startTask(config);
        final List<SourceRecord> secondRun = new ArrayList<>();
        pollUntil(secondRun, 120, () -> IncrementalSnapshotRecords.ids(secondRun, table).contains((long) rows));
        task.stop();
        assertThat(IncrementalSnapshotRecords.ids(secondRun, table)).as("Rows of the snapshot after the first restart")
                .containsExactlyElementsOf(LongStream.rangeClosed(4, rows).boxed().toList());
        assertThat(snapshot.containsMessage("CockroachDB has delivered the signal again")).as("The signal of the running snapshot arrived again").isTrue();

        // The connector has stopped after the last record before the first row that the snapshot emitted in
        // run 2. Without such a record it has stopped after that row.
        final int firstRowOfSecondRun = IncrementalSnapshotRecords.indexOf(secondRun, table, 1);
        final boolean stoppedBeforeARow = firstRowOfSecondRun > 0;
        LOGGER.info("Run 2 emitted {} record(s) before the first row of the snapshot", firstRowOfSecondRun);
        storedOffset.set(new HashMap<>(secondRun.get(stoppedBeforeARow ? firstRowOfSecondRun - 1 : firstRowOfSecondRun).sourceOffset()));

        // --- Run 3 continues after the last row of the offsets, and reads the table to its end. ---
        final LogInterceptor lastRun = new LogInterceptor("io.debezium.pipeline");
        final String finished = "incremental snapshotting of table '" + DATABASE_NAME + ".public." + table + "' finished";
        startTask(config);
        final List<SourceRecord> thirdRun = new ArrayList<>();
        pollUntil(thirdRun, 120, () -> lastRun.containsMessage(finished));
        // The rows of the last chunk are emitted before the query that finds no more rows.
        pollUntil(thirdRun, 3, () -> false);

        assertThat(lastRun.containsMessage(finished)).as("The snapshot has read the table to its end").isTrue();
        assertThat(IncrementalSnapshotRecords.ids(thirdRun, table)).as("Rows of the snapshot after the second restart")
                .containsExactlyElementsOf(LongStream.rangeClosed(stoppedBeforeARow ? 4 : 5, rows).boxed().toList());
        assertThat(pipeline.containsMessage("skipping and continuing streaming")).as("The snapshot has skipped the table").isFalse();
    }

    /**
     * An incremental snapshot continues after a restart that finds no resolved timestamp in the offsets
     * (debezium/dbz#3262). The records that the connector emits before the first resolved timestamp of its
     * changefeed have no cursor in their offsets, and a connector that starts with such offsets starts a
     * changefeed with an initial scan. The snapshot has read its next chunk by then, so the signals of that
     * chunk are rows of the scan and no changes: the window of the chunk would never close, and the snapshot
     * would read no row after it.
     */
    @Test
    public void shouldContinueAnIncrementalSnapshotAfterARestartWithoutAResolvedTimestamp() throws Exception {
        final int rows = 12;
        final String table = "sinkless_early_rows";
        final List<SourceRecord> secondRun = restartWithoutAResolvedTimestampDuringASnapshotOf(table, "sinkless_early_signal", rows, "initial");

        assertThat(IncrementalSnapshotRecords.ids(secondRun, table)).as("Rows of the snapshot after the restart")
                .containsExactlyElementsOf(LongStream.rangeClosed(4, rows).boxed().toList());
        assertThat(otherRowsOf(secondRun, table)).as("Rows of the initial scan after the restart")
                .containsAll(LongStream.rangeClosed(1, rows).boxed().toList());
    }

    /**
     * The same restart with a snapshot mode that has no initial scan (debezium/dbz#3262). The changefeed starts
     * at the time of its statement, and the signals of the chunk that the snapshot has read before are no
     * events of it at all.
     */
    @Test
    public void shouldContinueAnIncrementalSnapshotAfterARestartWithoutAResolvedTimestampAndWithoutAScan() throws Exception {
        final int rows = 12;
        final String table = "sinkless_noscan_rows";
        final List<SourceRecord> secondRun = restartWithoutAResolvedTimestampDuringASnapshotOf(table, "sinkless_noscan_signal", rows, "no_data");

        assertThat(IncrementalSnapshotRecords.ids(secondRun, table)).as("Rows of the snapshot after the restart")
                .containsExactlyElementsOf(LongStream.rangeClosed(4, rows).boxed().toList());
        assertThat(otherRowsOf(secondRun, table)).as("Rows of the table that are no rows of the snapshot").isEmpty();
    }

    /** The ids of the rows of a table in the records that are no rows of an incremental snapshot. */
    private static List<Long> otherRowsOf(List<SourceRecord> records, String table) {
        return records.stream()
                .filter(record -> record.topic().endsWith("." + table) && !IncrementalSnapshotRecords.isRow(record, table))
                .map(record -> ((Struct) record.value()).getStruct("after").getInt64("id"))
                .toList();
    }

    /**
     * Starts an incremental snapshot of a new table, stops the connector after the record of row 3, and starts
     * it again with the offsets of that record without a cursor, in the given snapshot mode. Returns the
     * records of the second run, which has to read the table to its end.
     */
    private List<SourceRecord> restartWithoutAResolvedTimestampDuringASnapshotOf(String table, String signals, int rows, String snapshotModeOfTheRestart)
            throws Exception {
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TABLE " + table + " (id INT8 PRIMARY KEY, name STRING NOT NULL)");
            stmt.execute("INSERT INTO " + table + " SELECT i, 'name-' || i::STRING FROM generate_series(1, " + rows + ") AS g(i)");
            stmt.execute("CREATE TABLE " + signals + " (id STRING PRIMARY KEY, type STRING NOT NULL, data STRING)");
        }
        final Map<String, String> config = sinklessConfig();
        config.put("table.include.list", "public." + signals + ",public." + table);
        config.put("signal.data.collection", DATABASE_NAME + ".public." + signals);
        config.put("incremental.snapshot.chunk.size", "2");

        // --- Run 1 starts the snapshot. ---
        startTask(config);
        final List<SourceRecord> firstRun = new ArrayList<>();
        pollUntil(firstRun, 120, () -> countOp(firstRun, "r") >= rows);
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("INSERT INTO " + signals + " VALUES ('early-snapshot', 'execute-snapshot', '{\"data-collections\": [\"" + DATABASE_NAME
                    + ".public." + table + "\"], \"type\": \"incremental\"}')");
        }
        pollUntil(firstRun, 120, () -> IncrementalSnapshotRecords.ids(firstRun, table).size() >= 3);
        assertThat(IncrementalSnapshotRecords.ids(firstRun, table)).as("Rows of the snapshot in run 1").startsWith(1L, 2L, 3L);
        task.stop();

        // The connector has stopped after the record of row 3, and no resolved timestamp had arrived by then:
        // the offsets have the row of the snapshot and no cursor.
        final Map<String, Object> afterRow3 = new HashMap<>(firstRun.get(IncrementalSnapshotRecords.indexOf(firstRun, table, 3)).sourceOffset());
        afterRow3.put("offset.cursor", CockroachDBOffsetContext.CURSOR_NOW);
        afterRow3.put(CockroachDBOffsetContext.SNAPSHOT_COMPLETED_KEY, "false");
        storedOffset.set(afterRow3);

        // --- Run 2 starts a changefeed without a cursor, and continues the snapshot after row 3. ---
        final LogInterceptor pipeline = new LogInterceptor("io.debezium.pipeline");
        final String finished = "incremental snapshotting of table '" + DATABASE_NAME + ".public." + table + "' finished";
        config.put("snapshot.mode", snapshotModeOfTheRestart);
        startTask(config);
        final List<SourceRecord> secondRun = new ArrayList<>();
        pollUntil(secondRun, 120, () -> pipeline.containsMessage(finished));
        // The rows of the last chunk are emitted before the query that finds no more rows.
        pollUntil(secondRun, 3, () -> false);

        assertThat(pipeline.containsMessage(finished)).as("The snapshot has read the table to its end").isTrue();
        return secondRun;
    }

    private static boolean isInsertedItem(SourceRecord record) {
        return record.topic().endsWith(".sinkless_items") && record.value() instanceof Struct
                && ((Struct) record.value()).getStruct("after") != null
                && "inserted".equals(((Struct) record.value()).getStruct("after").getString("name"));
    }

    private Map<String, String> sinklessConfig() {
        Map<String, String> config = new HashMap<>();
        config.put("name", "sinkless-cockroachdb-test");
        config.put("connector.class", "io.debezium.connector.cockroachdb.CockroachDBConnector");
        config.put("database.hostname", cockroachdb.getHost());
        config.put("database.port", String.valueOf(cockroachdb.getMappedPort(26257)));
        config.put("database.user", cockroachdb.getUsername());
        config.put("database.password", cockroachdb.getPassword());
        config.put("database.dbname", DATABASE_NAME);
        config.put("database.sslmode", "disable");
        config.put("database.server.name", "sinkless-test");
        config.put("topic.prefix", "sinkless-test");

        // Sinkless mode: change events stream back over the SQL connection. No sink URI, no
        // intermediate Kafka, no consumer security to configure.
        config.put("cockroachdb.changefeed.sink.type", "sinkless");
        config.put("cockroachdb.changefeed.include.diff", "true");
        config.put("cockroachdb.changefeed.resolved.interval", "5s");
        // snapshot.mode=initial -> the sinkless changefeed runs initial_scan='yes', so rows that
        // exist before the connector starts are emitted deterministically (op='r'). This avoids the
        // cursor=now race where DML produced before the changefeed is actually capturing would be
        // missed: a core changefeed is not visible in SHOW CHANGEFEED JOBS, so there is no reliable
        // external readiness signal; instead the test waits until the initial-scan reads arrive.
        config.put("snapshot.mode", "initial");
        config.put("offset.storage", "org.apache.kafka.connect.storage.MemoryOffsetBackingStore");
        return config;
    }

    private void startTask(Map<String, String> config) throws InterruptedException {
        task = new CockroachDBConnectorTask();
        task.initialize(createMockContext());
        LOGGER.info("Task initialized, starting in sinkless mode...");

        AtomicReference<Throwable> taskError = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(1);

        Thread taskThread = new Thread(() -> {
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
        taskThread.setDaemon(true);
        taskThread.start();

        boolean didStart = started.await(30, TimeUnit.SECONDS);
        if (taskError.get() != null) {
            LOGGER.error("Task failed to start", taskError.get());
        }
        assertThat(didStart).as("Task should start within 30 seconds").isTrue();
        assertThat(taskError.get()).as("Task should start without error").isNull();
    }

    /**
     * Polls the task until {@code done} is satisfied or {@code maxAttempts} elapse, accumulating
     * records into {@code sink}. Returns the number of records collected.
     */
    private long pollUntil(List<SourceRecord> sink, int maxAttempts, BooleanSupplier done)
            throws InterruptedException {
        for (int i = 0; i < maxAttempts && !done.getAsBoolean(); i++) {
            try {
                List<SourceRecord> records = task.poll();
                if (records != null && !records.isEmpty()) {
                    sink.addAll(records);
                    LOGGER.info("Poll attempt {}: received {} records (total: {})",
                            i + 1, records.size(), sink.size());
                }
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            catch (Exception e) {
                LOGGER.warn("Poll attempt {} failed: {}", i + 1, e.getMessage());
            }
            Thread.sleep(1000);
        }
        return sink.size();
    }

    private static long countOp(List<SourceRecord> records, String op) {
        return records.stream()
                .map(SourceRecord::value)
                .filter(v -> v instanceof Struct)
                .map(v -> (Struct) v)
                .filter(s -> s.schema().field("op") != null)
                .map(s -> s.getString("op"))
                .filter(op::equals)
                .count();
    }

    private SourceTaskContext createMockContext() {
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
                        return storedOffset.get();
                    }

                    @Override
                    public <T> Map<Map<String, T>, Map<String, Object>> offsets(
                                                                                Collection<Map<String, T>> partitions) {
                        Map<Map<String, T>, Map<String, Object>> result = new HashMap<>();
                        if (storedOffset.get() != null) {
                            partitions.forEach(partition -> result.put(partition, storedOffset.get()));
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
