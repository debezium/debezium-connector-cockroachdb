/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb.integration;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.cockroachdb.CockroachContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.format.Json;

/**
 * Verifies the time in the source block of an event (debezium/dbz#2925): {@code source.ts_ms},
 * {@code source.ts_us} and {@code source.ts_ns} of a create, an update and a delete are the time at which
 * CockroachDB committed the change, and a row of the initial scan has the time of the scan. The test compares
 * the fields with the MVCC timestamp that CockroachDB reports for the row. The rows of a run that only scans
 * come without a timestamp and have the time at which the connector started.
 * A change that follows a resolved timestamp carries it in {@code source.resolved_ts} (debezium/dbz#3270).
 */
@Testcontainers
public class CockroachDBSourceTimeIT {

    private static final String DATABASE_NAME = "source_time_db";
    private static final String TABLE_NAME = "timed_orders";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Container
    private static final CockroachContainer cockroachdb = new CockroachContainer(CockroachDBTestImage.NAME);

    private Connection connection;
    private Path offsetFile;
    private DebeziumEngine<ChangeEvent<String, String>> engine;
    private ExecutorService executor;

    @BeforeEach
    public void setUp() throws Exception {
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
            stmt.execute("DROP TABLE IF EXISTS " + TABLE_NAME);
            stmt.execute("CREATE TABLE " + TABLE_NAME + " (id INT PRIMARY KEY, amount DECIMAL(10,2))");
            stmt.execute("INSERT INTO " + TABLE_NAME + " VALUES (1, 100.00)");
        }

        offsetFile = Files.createTempFile("source-time-offsets", ".dat");
        Files.deleteIfExists(offsetFile);
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (engine != null) {
            engine.close();
        }
        if (executor != null) {
            executor.shutdownNow();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
        if (offsetFile != null) {
            Files.deleteIfExists(offsetFile);
        }
    }

    @Test
    public void shouldEmitTheTimeOfEachChangeAsTheSourceTime() throws Exception {
        Map<String, BigDecimal> written = new HashMap<>();
        Map<String, JsonNode> events = oneEventOfEachOperation(connectorProperties(), written);

        assertThat(sourceNanos(events.get("c"))).as("Create: the time of its commit").isEqualTo(wallTime(written.get("c")));
        assertThat(sourceNanos(events.get("u"))).as("Update: the time of its commit").isEqualTo(wallTime(written.get("u")));
        assertThat(sourceNanos(events.get("d"))).as("Delete: the time of its commit").isEqualTo(wallTime(written.get("d")));
        assertThat(sourceNanos(events.get("r"))).as("Row of the initial scan: the time of the scan")
                .isGreaterThan(wallTime(written.get("seed")))
                .isLessThan(sourceNanos(events.get("c")));
        for (JsonNode event : events.values()) {
            JsonNode source = event.path("source");
            assertThat(source.path("ts_us").asLong()).as("ts_us of %s", event.path("op").asText()).isEqualTo(source.path("ts_ns").asLong() / 1_000L);
            assertThat(source.path("ts_ms").asLong()).as("ts_ms of %s", event.path("op").asText()).isEqualTo(source.path("ts_ns").asLong() / 1_000_000L);
        }
    }

    @Test
    public void shouldEmitTheTimeOfTheTimestampThatTheChangefeedSendsWithEachRow() throws Exception {
        Properties properties = connectorProperties();
        properties.setProperty("cockroachdb.changefeed.include.updated", "true");
        Map<String, JsonNode> events = oneEventOfEachOperation(properties, new HashMap<>());

        // With this property source.ts_hlc is the timestamp of the updated option, which is where the time of
        // an event comes from. For the row of the initial scan it is the timestamp of the scan.
        for (JsonNode event : events.values()) {
            assertThat(sourceNanos(event)).as("Time of %s", event.path("op").asText())
                    .isEqualTo(wallTime(new BigDecimal(event.path("source").path("ts_hlc").asText())));
        }
    }

    @Test
    public void shouldEmitTheTimeOfTheScanForAScannedRowThatCarriesItsMvccTimestamp() throws Exception {
        Map<String, BigDecimal> written = new HashMap<>();
        Properties properties = connectorProperties();
        properties.setProperty("cockroachdb.changefeed.include.mvcc.timestamp", "true");
        Map<String, JsonNode> events = oneEventOfEachOperation(properties, written);

        // The row was written before the connector started. source.ts_hlc is the time of that write, and the
        // time of the event is the time of the scan, as it is for the snapshot records of other connectors.
        JsonNode scanned = events.get("r");
        assertThat(new BigDecimal(scanned.path("source").path("ts_hlc").asText())).isEqualByComparingTo(written.get("seed"));
        assertThat(sourceNanos(scanned)).as("Row of the initial scan: the time of the scan")
                .isGreaterThan(wallTime(written.get("seed")))
                .isLessThan(sourceNanos(events.get("c")));

        // For a change both are the time of the commit.
        JsonNode created = events.get("c");
        assertThat(new BigDecimal(created.path("source").path("ts_hlc").asText())).isEqualByComparingTo(written.get("c"));
        assertThat(sourceNanos(created)).as("Create: the time of its commit").isEqualTo(wallTime(written.get("c")));
    }

    @Test
    public void shouldEmitTheTimeOfTheStartForTheRowsOfARunThatOnlyScans() throws Exception {
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("INSERT INTO " + TABLE_NAME + " VALUES (2, 200.00), (3, 300.00)");
        }
        Properties properties = connectorProperties();
        properties.setProperty("snapshot.mode", "initial_only");

        long before = System.currentTimeMillis();
        List<JsonNode> events = start(properties);
        waitUntil(() -> rowsOfTheScan(events).size() >= 3, 60);
        long after = System.currentTimeMillis();

        // CockroachDB does not allow the updated option for a changefeed that only scans, and such a
        // changefeed sends no resolved timestamp. Its rows have the time at which the connector started.
        List<JsonNode> rows = rowsOfTheScan(events);
        assertThat(rows).hasSizeGreaterThanOrEqualTo(3);
        for (JsonNode row : rows) {
            assertThat(row.path("source").hasNonNull("ts_hlc")).as("No timestamp from the changefeed").isFalse();
            assertThat(sourceMillis(row)).as("The time of the start").isBetween(before, after);
            assertThat(sourceMillis(row)).as("The same time for every row").isEqualTo(sourceMillis(rows.get(0)));
            assertThat(row.path("source").hasNonNull("resolved_ts")).as("No resolved timestamp in a run that only scans").isFalse();
        }
    }

    @Test
    public void shouldEmitTheResolvedTimestampThatTheConnectorHasReceived() throws Exception {
        BigDecimal beforeTheStart = clusterTimestamp();
        List<JsonNode> events = start(connectorProperties());

        // The scan ends with the first resolved timestamp, so its first row comes before the connector has one.
        waitUntil(() -> !rowsOfTheScan(events).isEmpty(), 60);
        assertThat(rowsOfTheScan(events)).isNotEmpty();
        assertThat(rowsOfTheScan(events).get(0).path("source").hasNonNull("resolved_ts")).as("No resolved timestamp during the scan").isFalse();

        // CockroachDB sends a resolved timestamp every two seconds. A row that is inserted after one carries it.
        JsonNode create = null;
        BigDecimal committed = null;
        for (int id = 10; id < 40 && (create == null || !create.path("source").hasNonNull("resolved_ts")); id++) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("INSERT INTO " + TABLE_NAME + " VALUES (" + id + ", 1.00)");
            }
            committed = mvccTimestampOfRow(id);
            final int inserted = id;
            waitUntil(() -> createOf(events, inserted) != null, 60);
            create = createOf(events, inserted);
            assertThat(create).as("The create of row %s", inserted).isNotNull();
        }

        String resolved = create.path("source").path("resolved_ts").asText(null);
        assertThat(resolved).as("source.resolved_ts of a create after the scan").isNotNull().matches("\\d+\\.\\d{10}");
        // CockroachDB sends a row before the resolved timestamp that covers it, so the resolved timestamp that
        // the connector had when the row arrived is earlier than the commit of the row.
        assertThat(new BigDecimal(resolved)).isGreaterThan(beforeTheStart).isLessThan(committed);
    }

    /**
     * Starts the connector on a table with one row, then inserts a second row, updates the first one and
     * deletes the second one, each in a transaction of its own with a pause between them.
     *
     * @param written receives the MVCC timestamp of the row of the scan ({@code seed}), of the inserted row
     *            ({@code c}) and of the updated row ({@code u}), and the timestamp of the transaction that
     *            deleted the row ({@code d})
     * @return the first event of each operation
     */
    private Map<String, JsonNode> oneEventOfEachOperation(Properties properties, Map<String, BigDecimal> written) throws Exception {
        written.put("seed", mvccTimestampOfRow(1));

        List<JsonNode> events = start(properties);

        waitUntil(() -> firstOfEachOperation(events).containsKey("r"), 60);
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("INSERT INTO " + TABLE_NAME + " VALUES (2, 200.00)");
            written.put("c", mvccTimestampOfRow(2));
            Thread.sleep(1100);
            stmt.execute("UPDATE " + TABLE_NAME + " SET amount = 150.00 WHERE id = 1");
            written.put("u", mvccTimestampOfRow(1));
            Thread.sleep(1100);
            written.put("d", deleteRow(2));
        }
        waitUntil(() -> firstOfEachOperation(events).keySet().containsAll(List.of("r", "c", "u", "d")), 60);

        Map<String, JsonNode> first = firstOfEachOperation(events);
        assertThat(first).containsKeys("r", "c", "u", "d");
        return first;
    }

    /** Starts the connector and returns the list that receives its events. */
    private List<JsonNode> start(Properties properties) {
        List<JsonNode> events = new CopyOnWriteArrayList<>();
        engine = DebeziumEngine.create(Json.class)
                .using(properties)
                .notifying((ChangeEvent<String, String> record) -> {
                    if (record.value() != null) {
                        try {
                            events.add(MAPPER.readTree(record.value()));
                        }
                        catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }
                })
                .build();
        executor = Executors.newSingleThreadExecutor();
        executor.execute(engine);
        return events;
    }

    private static List<JsonNode> rowsOfTheScan(List<JsonNode> events) {
        return events.stream().filter(event -> "r".equals(event.path("op").asText())).toList();
    }

    private BigDecimal mvccTimestampOfRow(int id) throws Exception {
        try (Statement stmt = connection.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT crdb_internal_mvcc_timestamp FROM " + TABLE_NAME + " WHERE id = " + id)) {
            assertThat(rs.next()).isTrue();
            return rs.getBigDecimal(1);
        }
    }

    /** Deletes a row and returns the timestamp of the transaction that deleted it. */
    private BigDecimal deleteRow(int id) throws Exception {
        connection.setAutoCommit(false);
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("DELETE FROM " + TABLE_NAME + " WHERE id = " + id);
            final BigDecimal timestamp;
            try (ResultSet rs = stmt.executeQuery("SELECT cluster_logical_timestamp()")) {
                assertThat(rs.next()).isTrue();
                timestamp = rs.getBigDecimal(1);
            }
            connection.commit();
            return timestamp;
        }
        catch (Exception e) {
            connection.rollback();
            throw e;
        }
        finally {
            connection.setAutoCommit(true);
        }
    }

    private Properties connectorProperties() {
        Properties props = new Properties();
        props.setProperty("name", "source-time");
        props.setProperty("connector.class", "io.debezium.connector.cockroachdb.CockroachDBConnector");
        props.setProperty("offset.storage", "org.apache.kafka.connect.storage.FileOffsetBackingStore");
        props.setProperty("offset.storage.file.filename", offsetFile.toString());
        props.setProperty("offset.flush.interval.ms", "1000");
        props.setProperty("converter.schemas.enable", "false");

        props.setProperty("database.hostname", cockroachdb.getHost());
        props.setProperty("database.port", String.valueOf(cockroachdb.getMappedPort(26257)));
        props.setProperty("database.user", cockroachdb.getUsername());
        props.setProperty("database.password", cockroachdb.getPassword());
        props.setProperty("database.dbname", DATABASE_NAME);
        props.setProperty("database.sslmode", "disable");
        props.setProperty("database.server.name", "source-time");
        props.setProperty("topic.prefix", "sourcetime");

        props.setProperty("cockroachdb.changefeed.sink.type", "sinkless");
        props.setProperty("cockroachdb.changefeed.resolved.interval", "2s");
        props.setProperty("snapshot.mode", "initial");
        return props;
    }

    /** CockroachDB can deliver an event more than once, so the test takes the first event of each operation. */
    private BigDecimal clusterTimestamp() throws Exception {
        try (Statement stmt = connection.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT cluster_logical_timestamp()")) {
            assertThat(rs.next()).isTrue();
            return rs.getBigDecimal(1);
        }
    }

    /** The first create event of a row. CockroachDB can deliver an event more than once. */
    private static JsonNode createOf(List<JsonNode> events, int id) {
        return events.stream()
                .filter(event -> "c".equals(event.path("op").asText()) && event.path("after").path("id").asInt() == id)
                .findFirst()
                .orElse(null);
    }

    private static Map<String, JsonNode> firstOfEachOperation(List<JsonNode> events) {
        Map<String, JsonNode> first = new HashMap<>();
        for (JsonNode event : events) {
            first.putIfAbsent(event.path("op").asText(), event);
        }
        return first;
    }

    private static long sourceNanos(JsonNode event) {
        return event.path("source").path("ts_ns").asLong();
    }

    private static long sourceMillis(JsonNode event) {
        return event.path("source").path("ts_ms").asLong();
    }

    /** The wall time of a CockroachDB timestamp, in nanoseconds. */
    private static long wallTime(BigDecimal timestamp) {
        return timestamp.toBigInteger().longValueExact();
    }

    private static void waitUntil(BooleanSupplier condition, int maxSeconds) throws InterruptedException {
        for (int i = 0; i < maxSeconds && !condition.getAsBoolean(); i++) {
            Thread.sleep(1000);
        }
    }
}
