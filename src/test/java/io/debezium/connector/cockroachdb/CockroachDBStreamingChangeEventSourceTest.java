/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.data.Envelope;
import io.debezium.relational.TableId;

/**
 * Unit tests for the statically testable pieces of {@link CockroachDBStreamingChangeEventSource}:
 * the deduplication event identifier, changefeed reuse detection, and the generated
 * {@code CREATE CHANGEFEED} statement.
 *
 * <p>The dedup identifier must be derived from the schema-qualified {@link TableId}, the
 * operation, the timestamp, and the changefeed message key; dropping any component silently
 * discards events for same-named tables across schemas or for different rows that share a
 * timestamp (debezium/dbz#2283).</p>
 *
 * <p>The {@code cockroachdb.changefeed.kafka.sink.config} property passes CockroachDB's
 * {@code kafka_sink_config} changefeed option through as a single-quoted JSON literal
 * (debezium/dbz#2278). The general sink options are passed through as they are written.</p>
 *
 * @author Virag Tripathi
 */
public class CockroachDBStreamingChangeEventSourceTest {

    // ---------------------------------------------------------------------------------------
    // Dedup event identifier and changefeed reuse detection
    // ---------------------------------------------------------------------------------------

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static JsonNode event(String op, String tsNanos, String sourceTableName) throws Exception {
        // Mimic a CockroachDB enriched event. source.table_name is intentionally the same for
        // both schemas to prove the dedup key does not rely on it.
        return MAPPER.readTree("{"
                + "\"op\": \"" + op + "\","
                + "\"ts_ns\": " + tsNanos + ","
                + "\"after\": {\"id\": 1},"
                + "\"source\": {\"table_name\": \"" + sourceTableName + "\"}"
                + "}");
    }

    @Test
    public void shouldDistinguishSameTableNameAcrossSchemas() throws Exception {
        // Same table name "orders", different schemas, identical op and MVCC timestamp.
        TableId publicOrders = new TableId("demodb", "public", "orders");
        TableId inventoryOrders = new TableId("demodb", "inventory", "orders");

        JsonNode publicEvent = event("c", "1749572623476416439", "orders");
        JsonNode inventoryEvent = event("c", "1749572623476416439", "orders");

        String publicId = CockroachDBStreamingChangeEventSource.createEventId(publicOrders, publicEvent, "[1]");
        String inventoryId = CockroachDBStreamingChangeEventSource.createEventId(inventoryOrders, inventoryEvent, "[1]");

        assertThat(publicId).isNotNull();
        assertThat(inventoryId).isNotNull();
        assertThat(publicId).isNotEqualTo(inventoryId);
    }

    @Test
    public void shouldDistinguishDifferentRowsSharingOpAndTimestamp() throws Exception {
        // Two rows changed in the same transaction share op and ts_ns. Reproduced live with the
        // bank workload (debezium/dbz#2283): a transfer updates two accounts in one transaction,
        // and the second event was dropped as a duplicate, losing the row change.
        TableId bank = new TableId("bank", "public", "bank");
        JsonNode firstRow = event("u", "1784905282711794397", "bank");
        JsonNode secondRow = event("u", "1784905282711794397", "bank");

        String firstId = CockroachDBStreamingChangeEventSource.createEventId(bank, firstRow, "[871]");
        String secondId = CockroachDBStreamingChangeEventSource.createEventId(bank, secondRow, "[883]");

        assertThat(firstId).isNotNull();
        assertThat(secondId).isNotNull();
        assertThat(firstId).isNotEqualTo(secondId);
    }

    @Test
    public void shouldProduceStableIdForSameTableOpTimestampAndKey() throws Exception {
        TableId orders = new TableId("demodb", "public", "orders");
        JsonNode first = event("u", "100", "orders");
        JsonNode second = event("u", "100", "orders");

        assertThat(CockroachDBStreamingChangeEventSource.createEventId(orders, first, "[1]"))
                .isEqualTo(CockroachDBStreamingChangeEventSource.createEventId(orders, second, "[1]"));
    }

    @Test
    public void shouldDistinguishByOperationAndTimestamp() throws Exception {
        TableId orders = new TableId("demodb", "public", "orders");

        String create = CockroachDBStreamingChangeEventSource.createEventId(orders, event("c", "100", "orders"), "[1]");
        String update = CockroachDBStreamingChangeEventSource.createEventId(orders, event("u", "100", "orders"), "[1]");
        String laterUpdate = CockroachDBStreamingChangeEventSource.createEventId(orders, event("u", "200", "orders"), "[1]");

        assertThat(create).isNotEqualTo(update);
        assertThat(update).isNotEqualTo(laterUpdate);
    }

    @Test
    public void shouldNotDependOnSourceBlockBeingPresent() throws Exception {
        // No source block at all: the key still resolves from the TableId, op, ts_ns and row key.
        TableId orders = new TableId("demodb", "public", "orders");
        JsonNode noSource = MAPPER.readTree("{\"op\": \"c\", \"ts_ns\": 100, \"after\": {\"id\": 1}}");

        String id = CockroachDBStreamingChangeEventSource.createEventId(orders, noSource, "[1]");
        assertThat(id).isNotNull();
        assertThat(id).contains(orders.identifier());
    }

    @Test
    public void shouldTolerateMissingMessageKey() throws Exception {
        // A missing key must not fail id creation; dedup degrades to table, op and ts_ns.
        TableId orders = new TableId("demodb", "public", "orders");
        JsonNode event = event("c", "100", "orders");

        assertThat(CockroachDBStreamingChangeEventSource.createEventId(orders, event, null))
                .isEqualTo(CockroachDBStreamingChangeEventSource.createEventId(orders, event, null));
        assertThat(CockroachDBStreamingChangeEventSource.createEventId(orders, event, null)).isNotNull();
    }

    @Test
    public void shouldResolveNestedPayloadEnvelope() throws Exception {
        // Some envelopes wrap the change under a "payload" node; the key must read through it.
        TableId orders = new TableId("demodb", "public", "orders");
        JsonNode nested = MAPPER.readTree("{\"payload\": {\"op\": \"c\", \"ts_ns\": 100, \"after\": {\"id\": 1}}}");
        JsonNode flat = MAPPER.readTree("{\"op\": \"c\", \"ts_ns\": 100, \"after\": {\"id\": 1}}");

        assertThat(CockroachDBStreamingChangeEventSource.createEventId(orders, nested, "[1]"))
                .isEqualTo(CockroachDBStreamingChangeEventSource.createEventId(orders, flat, "[1]"));
    }

    private static JsonNode changefeedEvent(String op, String processedAt, String sourceTimestamps, String after) throws Exception {
        return MAPPER.readTree("{\"op\": \"" + op + "\", \"ts_ns\": " + processedAt + ", \"after\": " + after + ", "
                + "\"source\": {" + sourceTimestamps + ", \"node_id\": 1, \"table_name\": \"t\"}}");
    }

    @Test
    void givesAnEventThatCockroachDbDeliversAgainTheSameId() throws Exception {
        // Captured from v25.4.21: after PAUSE JOB and RESUME JOB the changefeed emitted this insert again.
        // The two messages differ only in the top-level ts_ns, the time at which the changefeed processed
        // them, so that field cannot identify the event (debezium/dbz#2927).
        final TableId table = new TableId("e", "public", "t");
        final String updated = "\"ts_hlc\": \"1795272958318972119.0000000000\"";
        final JsonNode first = changefeedEvent("c", "1795272958825342632", updated, "{\"id\": 10, \"v\": \"live\"}");
        final JsonNode again = changefeedEvent("c", "1795272985420500419", updated, "{\"id\": 10, \"v\": \"live\"}");

        assertThat(CockroachDBStreamingChangeEventSource.createEventId(table, again, "[10]"))
                .isEqualTo(CockroachDBStreamingChangeEventSource.createEventId(table, first, "[10]"));
    }

    @Test
    void keepsEventsOfTheSameRowApartByTheirTimestampAndImages() throws Exception {
        final TableId table = new TableId("e", "public", "t");
        final String updated = "\"ts_hlc\": \"1795272958318972119.0000000000\"";
        final String id = CockroachDBStreamingChangeEventSource.createEventId(table,
                changefeedEvent("u", "100", updated, "{\"id\": 1, \"v\": \"a2\"}"), "[1]");

        // A later change of the same row.
        assertThat(CockroachDBStreamingChangeEventSource.createEventId(table,
                changefeedEvent("u", "100", "\"ts_hlc\": \"1795272994376546985.0000000000\"", "{\"id\": 1, \"v\": \"a2\"}"), "[1]"))
                .isNotEqualTo(id);
        // The same timestamp with another row image, for example the row with a column that was added.
        assertThat(CockroachDBStreamingChangeEventSource.createEventId(table,
                changefeedEvent("u", "100", updated, "{\"d\": 5, \"id\": 1, \"v\": \"a2\"}"), "[1]"))
                .isNotEqualTo(id);
        // Another row that was changed in the same transaction.
        assertThat(CockroachDBStreamingChangeEventSource.createEventId(table,
                changefeedEvent("u", "100", updated, "{\"id\": 1, \"v\": \"a2\"}"), "[2]"))
                .isNotEqualTo(id);
    }

    @Test
    void usesTheMvccTimestampWhenTheUpdatedTimestampIsMissing() throws Exception {
        // A reused changefeed can have the mvcc_timestamp option without the updated option.
        final TableId table = new TableId("e", "public", "t");
        final String mvcc = "\"mvcc_timestamp\": \"1795272958318972119.0000000000\"";
        final JsonNode first = changefeedEvent("c", "1795272958825342632", mvcc, "{\"id\": 10, \"v\": \"live\"}");
        final JsonNode again = changefeedEvent("c", "1795272985420500419", mvcc, "{\"id\": 10, \"v\": \"live\"}");

        assertThat(CockroachDBStreamingChangeEventSource.createEventId(table, again, "[10]"))
                .isEqualTo(CockroachDBStreamingChangeEventSource.createEventId(table, first, "[10]"));
    }

    /** What the connector does with a changefeed event: emit it unless it is a copy of the last event of its row. */
    private static void deliver(CockroachDBStreamingChangeEventSource source, TableId table, String key, String op, String updated,
                                String value, List<String> emitted)
            throws Exception {
        final String row = CockroachDBStreamingChangeEventSource.rowId(table, key);
        // Every delivery has its own processing time.
        final String id = CockroachDBStreamingChangeEventSource.createEventId(table, changefeedEvent(op, String.valueOf(System.nanoTime()),
                "\"ts_hlc\": \"" + updated + ".0000000000\"", "{\"v\": \"" + value + "\"}"), key);
        if (!source.isCopyOfLastEvent(row, id)) {
            emitted.add(value);
            source.rememberDispatched(row, id);
        }
    }

    @Test
    void dropsACopyOfTheLastEventOfARow() throws Exception {
        final CockroachDBStreamingChangeEventSource source = source(baseConfig().build());
        final TableId table = new TableId("e", "public", "t");
        final List<String> emitted = new ArrayList<>();

        deliver(source, table, "[1]", "c", "100", "inserted", emitted);
        deliver(source, table, "[2]", "c", "100", "inserted in the same transaction", emitted);
        // CockroachDB delivers both events again.
        deliver(source, table, "[1]", "c", "100", "inserted", emitted);
        deliver(source, table, "[2]", "c", "100", "inserted in the same transaction", emitted);

        assertThat(emitted).containsExactly("inserted", "inserted in the same transaction");
    }

    @Test
    void doesNotTakeAnEventThatWasNotDispatchedForProcessed() throws Exception {
        final CockroachDBStreamingChangeEventSource source = source(baseConfig().build());
        final TableId table = new TableId("e", "public", "t");
        final String row = CockroachDBStreamingChangeEventSource.rowId(table, "[1]");
        final String id = CockroachDBStreamingChangeEventSource.createEventId(table,
                changefeedEvent("c", "1", "\"ts_hlc\": \"100.0000000000\"", "{\"v\": \"inserted\"}"), "[1]");

        // The event was looked up but failed before it was dispatched, so its copy must be processed.
        assertThat(source.isCopyOfLastEvent(row, id)).isFalse();
        assertThat(source.isCopyOfLastEvent(row, id)).isFalse();
        source.rememberDispatched(row, id);
        assertThat(source.isCopyOfLastEvent(row, id)).isTrue();
    }

    @Test
    void emitsTheEventsOfARowAgainInTheirOrderWhenItChangedMoreThanOnce() throws Exception {
        // Dropping every event that was seen before breaks the order of a row: the connector remembers a
        // limited number of events, so the older of two changes of a row can be forgotten while the newer
        // one is not. When CockroachDB delivers both again, the older one is emitted, the newer one is
        // dropped, and the row ends on its older version (debezium/dbz#2927).
        final CockroachDBStreamingChangeEventSource source = source(baseConfig().build());
        final TableId table = new TableId("e", "public", "t");
        final List<String> emitted = new ArrayList<>();

        deliver(source, table, "[1]", "u", "100", "older", emitted);
        for (int other = 2; other < 10_100; other++) {
            deliver(source, table, "[" + other + "]", "c", "200", "another row", emitted);
        }
        deliver(source, table, "[1]", "u", "300", "newer", emitted);
        emitted.clear();
        // CockroachDB delivers the two changes of the row again.
        deliver(source, table, "[1]", "u", "100", "older", emitted);
        deliver(source, table, "[1]", "u", "300", "newer", emitted);

        assertThat(emitted).containsExactly("older", "newer");
    }

    @Test
    void emitsTheEventsOfARowAgainInTheirOrderWhenBothAreRemembered() throws Exception {
        final CockroachDBStreamingChangeEventSource source = source(baseConfig().build());
        final TableId table = new TableId("e", "public", "t");
        final List<String> emitted = new ArrayList<>();

        deliver(source, table, "[1]", "u", "100", "older", emitted);
        deliver(source, table, "[1]", "u", "300", "newer", emitted);
        emitted.clear();
        deliver(source, table, "[1]", "u", "100", "older", emitted);
        deliver(source, table, "[1]", "u", "300", "newer", emitted);
        // A third delivery of the newer change alone is a copy of the last event of the row.
        deliver(source, table, "[1]", "u", "300", "newer", emitted);

        assertThat(emitted).containsExactly("older", "newer");
    }

    @Test
    void emitsScanRowsAsReadsWhileTheInitialScanIsInProgress() throws Exception {
        // CockroachDB reports the rows of an initial scan as creates.
        assertThat(CockroachDBStreamingChangeEventSource.operationFor(event("c", "100", "orders"), null, true))
                .isEqualTo(Envelope.Operation.READ);
    }

    @Test
    void keepsUpdatesAndDeletesThatArriveWhileTheInitialScanIsInProgress() throws Exception {
        // An update or a delete is a change made after the scan. CockroachDB can deliver it before the
        // first resolved timestamp, which ends the scan phase, and a delete emitted as a read has no key
        // (debezium/dbz#3142).
        final JsonNode delete = MAPPER.readTree("{\"op\": \"d\", \"ts_ns\": 100, \"after\": null}");

        assertThat(CockroachDBStreamingChangeEventSource.operationFor(event("u", "100", "orders"), null, true))
                .isEqualTo(Envelope.Operation.UPDATE);
        assertThat(CockroachDBStreamingChangeEventSource.operationFor(delete, null, true))
                .isEqualTo(Envelope.Operation.DELETE);
    }

    @Test
    void usesTheChangefeedOperationAfterTheInitialScan() throws Exception {
        final JsonNode delete = MAPPER.readTree("{\"op\": \"d\", \"ts_ns\": 100, \"after\": null}");

        assertThat(CockroachDBStreamingChangeEventSource.operationFor(event("c", "100", "orders"), null, false))
                .isEqualTo(Envelope.Operation.CREATE);
        assertThat(CockroachDBStreamingChangeEventSource.operationFor(event("u", "100", "orders"), null, false))
                .isEqualTo(Envelope.Operation.UPDATE);
        assertThat(CockroachDBStreamingChangeEventSource.operationFor(delete, null, false))
                .isEqualTo(Envelope.Operation.DELETE);
    }

    private static final BigDecimal SCAN_TIMESTAMP = new BigDecimal("1795243641446371339.0000000000");

    private static JsonNode eventAt(String op, String updatedTimestamp) throws Exception {
        return MAPPER.readTree("{\"op\": \"" + op + "\", \"ts_ns\": 100, \"after\": {\"id\": 1}, "
                + "\"source\": {\"ts_hlc\": \"" + updatedTimestamp + "\"}}");
    }

    @Test
    void tellsScanRowsFromRowsInsertedLaterByTheScanTimestamp() throws Exception {
        // With the updated option every scan row carries the timestamp of the scan, and a row inserted
        // later carries a later one. CockroachDB reports both as creates, and it can deliver the later row
        // before the first resolved timestamp, which ends the scan phase.
        final JsonNode scanRow = eventAt("c", "1795243641446371339.0000000000");
        final JsonNode insertedLater = eventAt("c", "1795243643012345678.0000000000");

        assertThat(CockroachDBStreamingChangeEventSource.operationFor(scanRow, SCAN_TIMESTAMP, true))
                .isEqualTo(Envelope.Operation.READ);
        assertThat(CockroachDBStreamingChangeEventSource.operationFor(insertedLater, SCAN_TIMESTAMP, true))
                .isEqualTo(Envelope.Operation.CREATE);

        // With the mvcc_timestamp option a scan row also carries the time of its last write, which is
        // earlier than the scan. Only the updated timestamp identifies the scan.
        final JsonNode scanRowWithMvccTimestamp = MAPPER.readTree("{\"op\": \"c\", \"ts_ns\": 100, \"after\": {\"id\": 1}, "
                + "\"source\": {\"mvcc_timestamp\": \"1795243000000000000.0000000000\", \"ts_hlc\": \"1795243641446371339.0000000000\"}}");
        assertThat(CockroachDBStreamingChangeEventSource.operationFor(scanRowWithMvccTimestamp, SCAN_TIMESTAMP, true))
                .isEqualTo(Envelope.Operation.READ);
    }

    @Test
    void readsScanRowsThatArriveAfterTheScanPhaseEnded() throws Exception {
        // The first resolved timestamp ends the scan phase for all tables. The connector can read it from
        // the topic of one table before it has read the scan rows of another table.
        final JsonNode scanRow = eventAt("c", "1795243641446371339.0000000000");
        final JsonNode insertedLater = eventAt("c", "1795243643012345678.0000000000");

        assertThat(CockroachDBStreamingChangeEventSource.operationFor(scanRow, SCAN_TIMESTAMP, false))
                .isEqualTo(Envelope.Operation.READ);
        assertThat(CockroachDBStreamingChangeEventSource.operationFor(insertedLater, SCAN_TIMESTAMP, false))
                .isEqualTo(Envelope.Operation.CREATE);
    }

    @Test
    void fallsBackToTheScanPhaseWhenTimestampsAreMissing() throws Exception {
        // A reused changefeed that was created without a cursor has no known scan timestamp, and events
        // of a changefeed without the updated option carry no timestamp to compare.
        final JsonNode withTimestamp = eventAt("c", "1795243643012345678.0000000000");
        final JsonNode withoutTimestamp = event("c", "100", "orders");

        assertThat(CockroachDBStreamingChangeEventSource.operationFor(withTimestamp, null, true))
                .isEqualTo(Envelope.Operation.READ);
        assertThat(CockroachDBStreamingChangeEventSource.operationFor(withoutTimestamp, SCAN_TIMESTAMP, true))
                .isEqualTo(Envelope.Operation.READ);
        assertThat(CockroachDBStreamingChangeEventSource.operationFor(withoutTimestamp, SCAN_TIMESTAMP, false))
                .isEqualTo(Envelope.Operation.CREATE);
    }

    @Test
    void readsTheScanTimestampFromAChangefeedDescription() {
        final String withCursor = "CREATE CHANGEFEED FOR TABLE demodb.public.orders INTO 'kafka://kafka:9092?topic_prefix=crdb.' "
                + "WITH OPTIONS (cursor = '1795243641446371339.0000000000', diff, enriched_properties = 'source', "
                + "envelope = 'enriched', full_table_name, initial_scan = 'yes', resolved = '10s', updated)";
        final String withoutCursor = "CREATE CHANGEFEED FOR TABLE demodb.public.cursor INTO 'kafka://kafka:9092?topic_prefix=crdb.' "
                + "WITH OPTIONS (enriched_properties = 'source', envelope = 'enriched', full_table_name, initial_scan = 'yes')";

        // ALTER CHANGEFEED keeps the cursor and removes initial_scan (captured from v25.4 and v26.4).
        final String altered = "CREATE CHANGEFEED FOR TABLE demodb.public.orders INTO 'kafka://kafka:9092?topic_prefix=crdb.' "
                + "WITH OPTIONS (cursor = '1795243641446371339.0000000000', diff, enriched_properties = 'source', "
                + "envelope = 'enriched', full_table_name, resolved = '10s', updated)";
        final String cursorInsideAnotherValue = "CREATE CHANGEFEED FOR TABLE demodb.public.orders INTO 'kafka://kafka:9092?topic_prefix=crdb.' "
                + "WITH OPTIONS (envelope = 'enriched', full_table_name, metrics_label = e'a, cursor = \\'1.0\\', b', updated)";
        final String wallClockCursor = "CREATE CHANGEFEED FOR TABLE demodb.public.orders INTO 'kafka://kafka:9092?topic_prefix=crdb.' "
                + "WITH OPTIONS (cursor = '2026-11-21 10:00:00', envelope = 'enriched', full_table_name, updated)";

        assertThat(CockroachDBStreamingChangeEventSource.changefeedCursor(withCursor)).isEqualByComparingTo(SCAN_TIMESTAMP);
        assertThat(CockroachDBStreamingChangeEventSource.changefeedCursor(altered)).isEqualByComparingTo(SCAN_TIMESTAMP);
        assertThat(CockroachDBStreamingChangeEventSource.changefeedCursor(withoutCursor)).isNull();
        assertThat(CockroachDBStreamingChangeEventSource.changefeedCursor(cursorInsideAnotherValue)).isNull();
        assertThat(CockroachDBStreamingChangeEventSource.changefeedCursor(wallClockCursor)).isNull();
        assertThat(CockroachDBStreamingChangeEventSource.changefeedCursor(null)).isNull();
    }

    @Test
    void createsEveryChangefeedWithTheUpdatedOption() {
        // The connector reads the updated timestamp of every event: it compares it with the cursor to
        // recognize the rows of an initial scan, and it identifies an event by it to drop events that
        // CockroachDB delivers more than once. cockroachdb.changefeed.include.updated is disabled here.
        final List<TableId> tables = List.of(new TableId("testdb", "public", "orders"));
        final CockroachDBStreamingChangeEventSource source = source(baseConfig().with("snapshot.mode", "initial").build());

        assertThat(withOptionNames(source.buildSinkChangefeedQuery(tables, "1795243641446371339.0000000000", false)))
                .containsExactly("full_table_name", "envelope", "enriched_properties", "updated", "resolved", "initial_scan", "cursor");
        assertThat(withOptionNames(source.buildSinklessChangefeedQuery(tables, "1795243641446371339.0000000000", false)))
                .containsExactly("envelope", "enriched_properties", "updated", "resolved", "initial_scan", "cursor");
        // A changefeed that resumes from a stored cursor.
        assertThat(withOptionNames(source.buildSinkChangefeedQuery(tables, "1795243641446371339.0000000000", true)))
                .containsExactly("full_table_name", "envelope", "enriched_properties", "updated", "resolved", "initial_scan", "cursor");
        // A changefeed without an initial scan and without a cursor.
        assertThat(withOptionNames(source(baseConfig().with("snapshot.mode", "no_data").build()).buildSinkChangefeedQuery(tables, null, false)))
                .containsExactly("full_table_name", "envelope", "enriched_properties", "updated", "resolved", "initial_scan");
    }

    @Test
    void failureOfTheSinkChangefeedDoesNotCarryTheSinkUri() throws Exception {
        final CockroachDBStreamingChangeEventSource source = source(baseConfig().with("snapshot.mode", "initial")
                .with("cockroachdb.changefeed.sink.uri", "kafka://broker:9093?sasl_enabled=true&sasl_user=app&sasl_password=s3cret").build());
        final Statement statement = statementOnAClusterAt("1795243641446371339.0000000000");
        // CockroachDB repeats the statement in the message of a syntax error.
        when(statement.execute(anyString())).thenAnswer(invocation -> {
            throw new SQLException("ERROR: at or near \"garbage\": syntax error\n  Detail: source SQL:\n" + invocation.getArgument(0), "42601");
        });

        SQLException failure = null;
        try {
            source.executeSinkChangefeed(statement, List.of(new TableId("testdb", "public", "orders")), null, false);
        }
        catch (SQLException e) {
            failure = e;
        }

        assertThat((Throwable) failure).isNotNull();
        assertThat(failure.getSQLState()).isEqualTo("42601");
        assertThat(failure.getMessage()).contains("syntax error", "sasl_password=********").doesNotContain("s3cret");
        assertThat(failure.getCause()).isNull();
    }

    @Test
    void consumerBootstrapServersAreTheBrokersOfTheSinkUri() {
        final Configuration.Builder withParameters = baseConfig()
                .with("cockroachdb.changefeed.sink.uri", "kafka://broker:9093?sasl_enabled=true&sasl_user=app&sasl_password=s3cret");

        assertThat(CockroachDBStreamingChangeEventSource.consumerBootstrapServers(new CockroachDBConnectorConfig(withParameters.build())))
                .isEqualTo("broker:9093");
        assertThat(CockroachDBStreamingChangeEventSource.consumerBootstrapServers(new CockroachDBConnectorConfig(
                withParameters.with("cockroachdb.changefeed.kafka.bootstrap.servers", "other:9092").build())))
                .isEqualTo("other:9092");
    }

    @Test
    void scansAtTheCurrentClusterTimestamp() throws Exception {
        final CockroachDBStreamingChangeEventSource source = source(baseConfig().with("snapshot.mode", "initial").build());
        final TableId orders = new TableId("testdb", "public", "orders");
        final Statement statement = statementOnAClusterAt("1795243641446371339.0000000000");

        final boolean recovered = source.executeSinkChangefeed(statement, List.of(orders), null, false);

        assertThat(recovered).isFalse();
        final ArgumentCaptor<String> queries = ArgumentCaptor.forClass(String.class);
        verify(statement).execute(queries.capture());
        assertThat(queries.getValue()).contains("initial_scan = 'yes'", "cursor = '1795243641446371339.0000000000'", " updated,");
        assertThat(source.scanTimestamp(orders)).isEqualByComparingTo(SCAN_TIMESTAMP);
        // CockroachDB evaluates the timestamp only in a SERIALIZABLE transaction, and the session can default
        // to READ COMMITTED. With auto-commit the connector opens and ends that transaction itself.
        final Statement timestampStatement = statement.getConnection().createStatement();
        final InOrder order = inOrder(timestampStatement, statement);
        order.verify(timestampStatement).execute("BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE");
        order.verify(timestampStatement).executeQuery("SELECT cluster_logical_timestamp()::STRING");
        order.verify(timestampStatement).execute("ROLLBACK");
        order.verify(statement).execute(anyString());
    }

    private static Statement statementOnAClusterAt(String clusterTimestamp) throws SQLException {
        final Statement statement = mock(Statement.class, RETURNS_DEEP_STUBS);
        when(statement.getConnection().getAutoCommit()).thenReturn(true);
        when(statement.getConnection().createStatement().executeQuery(anyString()).next()).thenReturn(true);
        when(statement.getConnection().createStatement().executeQuery(anyString()).getString(1)).thenReturn(clusterTimestamp);
        return statement;
    }

    @Test
    public void shouldDetectEnrichedEnvelopeInChangefeedDescription() {
        // The connector reuses an existing changefeed only if it was created with envelope='enriched'.
        assertThat(CockroachDBStreamingChangeEventSource.changefeedUsesEnrichedEnvelope(
                "CREATE CHANGEFEED ... WITH OPTIONS (envelope = 'enriched', full_table_name)")).isTrue();
        assertThat(CockroachDBStreamingChangeEventSource.changefeedUsesEnrichedEnvelope(
                "CREATE CHANGEFEED ... WITH OPTIONS (envelope='enriched')")).isTrue();
    }

    @Test
    public void shouldRejectNonEnrichedEnvelopeInChangefeedDescription() {
        assertThat(CockroachDBStreamingChangeEventSource.changefeedUsesEnrichedEnvelope(
                "CREATE CHANGEFEED ... WITH OPTIONS (envelope = 'wrapped')")).isFalse();
        assertThat(CockroachDBStreamingChangeEventSource.changefeedUsesEnrichedEnvelope(
                "CREATE CHANGEFEED ... WITH OPTIONS (full_table_name)")).isFalse();
        assertThat(CockroachDBStreamingChangeEventSource.changefeedUsesEnrichedEnvelope(null)).isFalse();
    }

    // ---------------------------------------------------------------------------------------
    // kafka_sink_config emission in the generated CREATE CHANGEFEED statement
    // ---------------------------------------------------------------------------------------

    private static final String FLUSH_CONFIG = "{\"Flush\": {\"Messages\": 100, \"Frequency\": \"500ms\"}}";

    // ---------------------------------------------------------------------------------------
    // Names of the intermediate topics (debezium/dbz#3247)
    // ---------------------------------------------------------------------------------------

    @Test
    void namesTheTopicOfATableAsCockroachDBDoes() {
        final CockroachDBStreamingChangeEventSource source = source(baseConfig().build());

        assertThat(source.buildTopicName(new TableId("testdb", "public", "orders"))).isEqualTo("crdb.testdb.public.orders");
        assertThat(source.buildTopicName(new TableId("testdb", "public", "Order Items"))).isEqualTo("crdb.testdb.public.Order_u0020_Items");
        assertThat(source.buildTopicName(new TableId("testdb", "public", "t$dollar"))).isEqualTo("crdb.testdb.public.t_u0024_dollar");
        assertThat(source.buildTopicName(new TableId("testdb", "my schema", "caf\u00e9"))).isEqualTo("crdb.testdb.my_u0020_schema.caf_u00e9_");
        assertThat(source.buildTopicName(new TableId("testdb", "public", "events_u2024_archive")))
                .isEqualTo("crdb.testdb.public.events_u005f__u0075__u0032__u0030__u0032__u0034__u005f_archive");
        // Kafka accepts a dot, so CockroachDB leaves the dot of a name as it is.
        assertThat(source.buildTopicName(new TableId("testdb", "public", "dotted.name"))).isEqualTo("crdb.testdb.public.dotted.name");
    }

    @Test
    void namesTheTopicWithTheSinkTopicPrefixAsItIs() {
        final Configuration config = baseConfig().with("cockroachdb.changefeed.sink.topic.prefix", "env-prod-").build();

        assertThat(source(config).buildTopicName(new TableId("testdb", "public", "Order Items")))
                .isEqualTo("env-prod-testdb.public.Order_u0020_Items");
    }

    @Test
    void mapsEveryTopicToItsTable() {
        final TableId orders = new TableId("testdb", "public", "orders");
        final TableId items = new TableId("testdb", "public", "Order Items");

        assertThat(source(baseConfig().build()).topicsOf(List.of(orders, items)))
                .containsOnlyKeys("crdb.testdb.public.orders", "crdb.testdb.public.Order_u0020_Items")
                .containsEntry("crdb.testdb.public.orders", orders)
                .containsEntry("crdb.testdb.public.Order_u0020_Items", items);
    }

    @Test
    void refusesTwoTablesWhoseTopicIsTheSameAfterTheCut() {
        final String longName = "t".repeat(ChangefeedTopicName.MAX_LENGTH);
        final List<TableId> tables = List.of(new TableId("testdb", "public", longName + "1"), new TableId("testdb", "public", longName + "2"));

        assertThatThrownBy(() -> source(baseConfig().build()).topicsOf(tables))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("\"testdb\".\"public\".\"" + longName + "1\"")
                .hasMessageContaining("\"testdb\".\"public\".\"" + longName + "2\"")
                .hasMessageContaining("have the same changefeed topic '" + ("crdb.testdb.public." + longName).substring(0, ChangefeedTopicName.MAX_LENGTH) + "'");
    }

    @Test
    void sinklessChangefeedHasNoTopicsThatCouldBeTheSame() {
        final Configuration config = baseConfig().with("cockroachdb.changefeed.sink.type", "sinkless").build();
        final String longName = "t".repeat(ChangefeedTopicName.MAX_LENGTH);
        final List<TableId> tables = List.of(new TableId("testdb", "public", longName + "1"), new TableId("testdb", "public", longName + "2"));

        assertThat(source(config).topicsOf(tables)).hasSize(1);
    }

    private CockroachDBStreamingChangeEventSource source(Configuration config) {
        return new CockroachDBStreamingChangeEventSource(new CockroachDBConnectorConfig(config), null, null, null, null);
    }

    private Configuration.Builder baseConfig() {
        return Configuration.create()
                .with("database.hostname", "localhost")
                .with("database.port", "26257")
                .with("database.user", "root")
                .with("database.dbname", "testdb")
                .with("database.server.name", "test")
                .with("topic.prefix", "crdb")
                .with("cockroachdb.changefeed.sink.type", "kafka")
                .with("cockroachdb.changefeed.sink.uri", "kafka://kafka:9092");
    }

    @Test
    void recognizesOnlyCockroachDbHistoricalCursorFailures() {
        SQLException missingAtCursor = new SQLException(
                "failed to resolve targets in the CHANGEFEED stmt: table does not exist "
                        + "HINT: do the targets exist at the specified cursor time 1?",
                "42P01");
        SQLException belowGcThreshold = new SQLException(
                "batch timestamp 1 must be after replica GC threshold 2", "XXUUU");

        assertThat(CockroachDBStreamingChangeEventSource.isInvalidCursorRejection(missingAtCursor)).isTrue();
        assertThat(CockroachDBStreamingChangeEventSource.isInvalidCursorRejection(belowGcThreshold)).isTrue();
        assertThat(CockroachDBStreamingChangeEventSource.isInvalidCursorRejection(
                new SQLException("table orders does not exist", "42P01"))).isFalse();
        assertThat(CockroachDBStreamingChangeEventSource.isInvalidCursorRejection(
                new SQLException("connection refused", "08001"))).isFalse();
        // CockroachDB adds the hint to every failure to look the tables up at a cursor, also to one that passes.
        assertThat(CockroachDBStreamingChangeEventSource.isInvalidCursorRejection(new SQLException(
                "failed to resolve targets in the CHANGEFEED stmt: query execution canceled "
                        + "HINT: do the targets exist at the specified cursor time 1?",
                "XXUUU"))).isFalse();
    }

    @Test
    void retriesSinkChangefeedOnceWithANewInitialScanForWhenNeeded() throws Exception {
        CockroachDBStreamingChangeEventSource source = source(baseConfig()
                .with("snapshot.mode", "when_needed")
                .build());
        Statement statement = statementOnAClusterAt("1795243641446371339.0000000000");
        SQLException staleCursor = new SQLException("failed to resolve targets in the CHANGEFEED stmt: table \"testdb.public.orders\" does not "
                + "exist HINT: do the targets exist at the specified cursor time 1?", "XXUUU");
        doThrow(staleCursor).doReturn(false).when(statement).execute(anyString());

        TableId orders = new TableId("testdb", "public", "orders");
        boolean recovered = source.executeSinkChangefeed(statement, List.of(orders), "1.0000000000", true);

        assertThat(recovered).isTrue();
        ArgumentCaptor<String> queries = ArgumentCaptor.forClass(String.class);
        verify(statement, times(2)).execute(queries.capture());
        assertThat(queries.getAllValues().get(0))
                .contains("cursor = '1.0000000000'", "initial_scan = 'no'");
        // The new scan runs at the current cluster timestamp, not at the rejected cursor.
        assertThat(queries.getAllValues().get(1))
                .contains("initial_scan = 'yes'", "cursor = '1795243641446371339.0000000000'");
        assertThat(source.scanTimestamp(orders)).isEqualByComparingTo(SCAN_TIMESTAMP);
    }

    @Test
    void doesNotRetryInvalidCursorOutsideWhenNeededMode() throws Exception {
        CockroachDBStreamingChangeEventSource source = source(baseConfig()
                .with("snapshot.mode", "initial")
                .build());
        Statement statement = mock(Statement.class);
        SQLException staleCursor = new SQLException("failed to resolve targets in the CHANGEFEED stmt: table \"testdb.public.orders\" does not "
                + "exist HINT: do the targets exist at the specified cursor time 1?", "XXUUU");
        doThrow(staleCursor).when(statement).execute(anyString());

        // The rejection is passed on with what the operator can do about it, and the statement is not run again.
        assertThatThrownBy(() -> source.executeSinkChangefeed(
                statement, List.of(new TableId("testdb", "public", "orders")), "1.0000000000", true))
                .hasCause(staleCursor);
        verify(statement, times(1)).execute(anyString());
    }

    @Test
    void saysThatThePrivilegeIsCheckedAsOfTheCursor() throws Exception {
        // The text as CockroachDB v25.4.21 and v26.4.1 return it. With a cursor from before the GRANT they
        // return it although the user has the privilege by now.
        SQLException noPrivilege = new SQLException("ERROR: user \"cdc\" requires the CHANGEFEED privilege on all target tables to be able to "
                + "run an enterprise changefeed", "42501");
        Statement statement = mock(Statement.class);
        doThrow(noPrivilege).when(statement).execute(anyString());
        List<TableId> tables = List.of(new TableId("testdb", "public", "orders"));
        CockroachDBStreamingChangeEventSource source = source(baseConfig().with("snapshot.mode", "no_data").build());

        assertThatThrownBy(() -> source.executeSinkChangefeed(statement, tables, "1795332885584348201.0000000000", true))
                .isInstanceOfSatisfying(SQLException.class, failure -> assertThat(failure.getSQLState()).isEqualTo("42501"))
                .hasMessageContaining("requires the CHANGEFEED privilege")
                .hasMessageContaining("checks the privilege as of the cursor")
                .hasCause(noPrivilege);
        // Without a cursor the error is passed on as it is.
        assertThatThrownBy(() -> source.executeSinkChangefeed(statement, tables, null, false)).isSameAs(noPrivilege);

        // Another missing privilege says nothing about the cursor.
        SQLException noSinkPrivilege = new SQLException("ERROR: only users with the admin role or the EXTERNALIOIMPLICITACCESS system "
                + "privilege are allowed to access the specified kafka URI", "42501");
        doThrow(noSinkPrivilege).when(statement).execute(anyString());
        assertThatThrownBy(() -> source.executeSinkChangefeed(statement, tables, "1795332885584348201.0000000000", true))
                .isSameAs(noSinkPrivilege);
    }

    @Test
    void namesTheSnapshotModeThatScansAgainWhenTheCursorIsTooOld() throws Exception {
        SQLException tooOld = new SQLException("ERROR: batch timestamp 1795332885.584348201,0 must be after replica GC threshold "
                + "1795332894.103672556,0 (r79: /{Table/106-Max})", "XXUUU");
        Statement statement = mock(Statement.class);
        doThrow(tooOld).when(statement).execute(anyString());
        List<TableId> tables = List.of(new TableId("testdb", "public", "orders"));

        CockroachDBStreamingChangeEventSource source = source(baseConfig().with("snapshot.mode", "initial").build());
        assertThatThrownBy(() -> source.executeSinkChangefeed(statement, tables, "1795332885584348201.0000000000", true))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("must be after replica GC threshold")
                .hasMessageContaining("snapshot mode when_needed")
                .hasCause(tooOld);
        // Without a cursor the error is passed on as it is.
        CockroachDBStreamingChangeEventSource firstStart = source(baseConfig().with("snapshot.mode", "no_data").build());
        assertThatThrownBy(() -> firstStart.executeSinkChangefeed(statement, tables, null, false)).isSameAs(tooOld);
    }

    @Test
    void saysThatATableWithMoreThanOneColumnFamilyCannotBeCaptured() {
        // The texts as CockroachDB v25.4.21 and v26.4.1 return them: for a changefeed that is created for such a
        // table, and for a running changefeed whose table gets a second column family. The first names an option
        // that the connector does not pass on.
        SQLException columnFamilies = new SQLException("ERROR: CHANGEFEED targeting a table (orders) with multiple column families requires "
                + "WITH split_column_families and will emit multiple events per row.", "XXUUU");
        SQLException columnFamilyAdded = new SQLException("ERROR: CHANGEFEED created on a table with a single column family (orders) cannot now "
                + "target a table with 2 families. targets: {Size:1 m:map[106:{wholeTable:0x4016941500 byFamilyName:map[]}]}, tableDesc: "
                + "tabledesc.immutable: {ID: 106, Version: 2}", "XXUUU");
        CockroachDBStreamingChangeEventSource source = source(baseConfig().build());

        for (SQLException failure : List.of(columnFamilies, columnFamilyAdded)) {
            SQLException withHint = source.withColumnFamilyHint(failure);

            assertThat((Throwable) withHint)
                    .hasMessageStartingWith(failure.getMessage())
                    .hasMessageEndingWith("it cannot capture a table with more than one column family. Remove the table from the tables "
                            + "that the connector captures.")
                    .hasCause(failure);
            assertThat(withHint.getSQLState()).isEqualTo("XXUUU");
            // The hint is added once.
            assertThat((Throwable) source.withColumnFamilyHint(withHint)).isSameAs(withHint);
        }
        // Another error is returned as it is, also one without a message.
        SQLException unknownSink = new SQLException("ERROR: unsupported sink: nosuch", "XXUUU");
        assertThat((Throwable) source.withColumnFamilyHint(unknownSink)).isSameAs(unknownSink);
        SQLException withoutMessage = new SQLException();
        assertThat((Throwable) source.withColumnFamilyHint(withoutMessage)).isSameAs(withoutMessage);
    }

    @Test
    void saysWhatToDoWhenATableIsNewerThanTheCursor() throws Exception {
        // The text as CockroachDB v26.4.1 returns it.
        SQLException newer = new SQLException("ERROR: failed to resolve targets in the CHANGEFEED stmt: table \"testdb.public.orders\" does "
                + "not exist\n  Hint: do the targets exist at the specified cursor time 1795343265.665877422,0?", "XXUUU");
        Statement statement = mock(Statement.class);
        doThrow(newer).when(statement).execute(anyString());
        List<TableId> tables = List.of(new TableId("testdb", "public", "orders"));

        CockroachDBStreamingChangeEventSource source = source(baseConfig().with("snapshot.mode", "initial").build());
        assertThatThrownBy(() -> source.executeSinkChangefeed(statement, tables, "1795332885584348201.0000000000", true))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("do the targets exist at the specified cursor time")
                .hasMessageContaining("did not exist at the cursor")
                .hasMessageContaining("snapshot mode when_needed")
                .hasCause(newer);
    }

    @Test
    void doesNotRetryUnrelatedSqlFailuresInWhenNeededMode() throws Exception {
        CockroachDBStreamingChangeEventSource source = source(baseConfig()
                .with("snapshot.mode", "when_needed")
                .build());
        Statement statement = mock(Statement.class);
        SQLException permissionDenied = new SQLException("user does not have CHANGEFEED privilege", "42501");
        doThrow(permissionDenied).when(statement).execute(anyString());

        assertThatThrownBy(() -> source.executeSinkChangefeed(
                statement, List.of(new TableId("testdb", "public", "orders")), "1.0000000000", true))
                .isSameAs(permissionDenied);
        verify(statement, times(1)).execute(anyString());
    }

    @Test
    void passesSinkOptionsThroughUnchanged() {
        // CockroachDB takes most option values as quoted strings, for example a duration.
        final Configuration config = baseConfig()
                .with("cockroachdb.changefeed.sink.options", "min_checkpoint_frequency = '10s', protect_data_from_gc_on_pause")
                .build();
        final List<TableId> tables = List.of(new TableId("testdb", "public", "orders"));

        assertThat(source(config).buildSinkChangefeedQuery(tables, null, false))
                .contains(" WITH full_table_name, min_checkpoint_frequency = '10s', protect_data_from_gc_on_pause, envelope = 'enriched'");
        assertThat(source(config).buildSinklessChangefeedQuery(tables, null, false))
                .contains(" WITH min_checkpoint_frequency = '10s', protect_data_from_gc_on_pause, envelope = 'enriched'");
    }

    @Test
    void putsSinkOptionsBeforeTheOptionsThatTheConnectorSets() {
        // When an option is given twice, CockroachDB uses the last value (measured on v25.4.21 and v26.4.1).
        // The connector depends on its own envelope, cursor and initial scan, so its options come last.
        final Configuration config = baseConfig()
                .with("snapshot.mode", "no_data")
                .with("cockroachdb.changefeed.sink.options", "envelope = 'wrapped', cursor = '1.0000000000', initial_scan = 'yes'")
                .build();
        final List<TableId> tables = List.of(new TableId("testdb", "public", "orders"));

        for (String query : List.of(source(config).buildSinkChangefeedQuery(tables, "2.0000000000", true),
                source(config).buildSinklessChangefeedQuery(tables, "2.0000000000", true))) {
            assertThat(query.indexOf("envelope = 'enriched'")).isGreaterThan(query.indexOf("envelope = 'wrapped'"));
            assertThat(query.indexOf("cursor = '2.0000000000'")).isGreaterThan(query.indexOf("cursor = '1.0000000000'"));
            assertThat(query.indexOf("initial_scan = 'no'")).isGreaterThan(query.indexOf("initial_scan = 'yes'"));
        }
    }

    @Test
    void appendsKafkaSinkConfigAsQuotedLiteral() {
        Configuration config = baseConfig()
                .with("cockroachdb.changefeed.kafka.sink.config", FLUSH_CONFIG)
                .build();
        String query = source(config).buildSinkChangefeedQuery(
                List.of(new TableId("testdb", "public", "orders")), null, false);
        assertThat(query).contains("kafka_sink_config='" + FLUSH_CONFIG + "'");
    }

    @Test
    void omitsKafkaSinkConfigWhenUnset() {
        String query = source(baseConfig().build()).buildSinkChangefeedQuery(
                List.of(new TableId("testdb", "public", "orders")), null, false);
        assertThat(query).doesNotContain("kafka_sink_config");
    }

    @Test
    void escapesSingleQuotesInsideJsonValues() {
        Configuration config = baseConfig()
                .with("cockroachdb.changefeed.kafka.sink.config", "{\"Flush\": {\"Frequency\": \"1s\"}, \"note\": \"o'brien\"}")
                .build();
        String query = source(config).buildSinkChangefeedQuery(
                List.of(new TableId("testdb", "public", "orders")), null, false);
        assertThat(query).contains("o''brien");
        assertThat(query).doesNotContain("o'brien'}");
    }

    @Test
    void rejectsValuesThatAreNotJson() {
        Configuration config = baseConfig()
                .with("cockroachdb.changefeed.kafka.sink.config", "not json at all")
                .build();
        CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);
        assertThat(connectorConfig.validateAndRecord(
                List.of(CockroachDBConnectorConfig.CHANGEFEED_KAFKA_SINK_CONFIG), s -> {
                })).isFalse();
    }

    // ---------------------------------------------------------------------------------------
    // Reused-changefeed table-set check (debezium/dbz#2319): a reused job frozen at creation
    // can capture tables that were since removed from table.include.list; the connector must
    // detect and name them. Description format captured from a real v25.4.13 job.
    // ---------------------------------------------------------------------------------------

    private static final String MULTI_TABLE_DESCRIPTION = "CREATE CHANGEFEED FOR TABLE fdasbookdbo_account, "
            + "TABLE journal, TABLE tax_cost_basis INTO 'null://x?topic_prefix=gmf.' "
            + "WITH OPTIONS (diff, enriched_properties = 'source', envelope = 'enriched', full_table_name, "
            + "resolved = '10s', updated)";

    @Test
    public void shouldParseCapturedTablesFromJobDescription() {
        assertThat(CockroachDBStreamingChangeEventSource.parseChangefeedTables(MULTI_TABLE_DESCRIPTION))
                .containsExactly("fdasbookdbo_account", "journal", "tax_cost_basis");
    }

    @Test
    public void shouldParseQualifiedAndQuotedTableNames() {
        String description = "CREATE CHANGEFEED FOR TABLE prf1fdasbook.fdasbookdbo.account, "
                + "TABLE prf1fdasbook.fdasbookdbo.\"order\" INTO 'kafka://k:9092?topic_prefix=x.' WITH OPTIONS (envelope = 'enriched')";
        assertThat(CockroachDBStreamingChangeEventSource.parseChangefeedTables(description))
                .containsExactly("prf1fdasbook.fdasbookdbo.account", "prf1fdasbook.fdasbookdbo.order");
    }

    @Test
    void findsTheEndOfTheTableListOutsideAQuotedName() {
        // The name of the table has the word that ends the list of tables.
        String description = "CREATE CHANGEFEED FOR TABLE demodb.public.\"Moved INTO Archive\", TABLE demodb.public.\"Waiting FOR Review\" "
                + "INTO 'kafka://k:9092?topic_prefix=x.' WITH OPTIONS (envelope = 'enriched')";

        assertThat(CockroachDBStreamingChangeEventSource.parseChangefeedTables(description))
                .containsExactly("demodb.public.Moved INTO Archive", "demodb.public.Waiting FOR Review");
        assertThat(CockroachDBStreamingChangeEventSource.descriptionCapturesTable(
                description, new TableId("demodb", "public", "Moved INTO Archive"))).isTrue();
        assertThat(CockroachDBStreamingChangeEventSource.descriptionCapturesTable(
                description, new TableId("demodb", "public", "Moved"))).isFalse();
    }

    @Test
    void writesTheTopicPrefixIntoTheSinkUriAsAUrlParameter() {
        // CockroachDB reads the sink URI as a URL, so a plus sign in a parameter is a space, and an ampersand
        // ends the parameter.
        List<TableId> tables = List.of(new TableId("demodb", "public", "orders"));

        assertThat(source(baseConfig().with("cockroachdb.changefeed.sink.topic.prefix", "dev+test.").build())
                .buildSinkChangefeedQuery(tables, null, false)).contains("topic_prefix=dev%2Btest.'");
        assertThat(source(baseConfig().with("cockroachdb.changefeed.sink.topic.prefix", "a b&c=d.").build())
                .buildSinkChangefeedQuery(tables, null, false)).contains("topic_prefix=a+b%26c%3Dd.'");
        assertThat(source(baseConfig().with("cockroachdb.changefeed.sink.topic.prefix", "it's.").build())
                .buildSinkChangefeedQuery(tables, null, false)).contains("topic_prefix=it%27s.'");
        // A prefix of letters, digits, dots, hyphens and underscores is written as before.
        assertThat(source(baseConfig().with("cockroachdb.changefeed.sink.topic.prefix", "env-prod_2.crdb.").build())
                .buildSinkChangefeedQuery(tables, null, false)).contains("topic_prefix=env-prod_2.crdb.'");
    }

    @Test
    void findsTheTopicPrefixOfAJobInTheFormInWhichItIsWritten() {
        String encoded = "CREATE CHANGEFEED FOR TABLE d.public.t INTO 'kafka://kafka:9092?topic_prefix=dev%2Btest.' WITH OPTIONS (envelope = 'enriched')";
        // Written without encoding, CockroachDB reads the plus sign as a space: the topics of that changefeed
        // have another prefix.
        String raw = "CREATE CHANGEFEED FOR TABLE d.public.t INTO 'kafka://kafka:9092?topic_prefix=dev+test.' WITH OPTIONS (envelope = 'enriched')";

        assertThat(CockroachDBStreamingChangeEventSource.descriptionHasTopicPrefix(encoded, "dev+test.")).isTrue();
        assertThat(CockroachDBStreamingChangeEventSource.descriptionHasTopicPrefix(raw, "dev+test.")).isFalse();
        assertThat(CockroachDBStreamingChangeEventSource.descriptionHasTopicPrefix(raw, "dev test.")).isTrue();
    }

    @Test
    void readsTheColumnsOfAMessageKeyWithAndWithoutItsSchema() throws Exception {
        // The keys of CockroachDB v25.4 for the enriched envelope, with and without the schema property.
        JsonNode withSchema = MAPPER.readTree("{\"payload\": {\"id\": 7}, \"schema\": {\"fields\": [{\"field\": \"id\", "
                + "\"optional\": false, \"type\": \"int64\"}], \"name\": \"orders.key\", \"optional\": false, \"type\": \"struct\"}}");
        JsonNode plain = MAPPER.readTree("{\"id\": 7}");

        assertThat(CockroachDBStreamingChangeEventSource.columnsOfMessageKey(withSchema)).isEqualTo(plain);
        assertThat(CockroachDBStreamingChangeEventSource.columnsOfMessageKey(plain)).isSameAs(plain);
        assertThat(CockroachDBStreamingChangeEventSource.columnsOfMessageKey(null)).isNull();
    }

    @Test
    void readsTheMessageKeyOfATableWithAKeyColumnNamedPayload() throws Exception {
        // CREATE TABLE messages (payload INT8 PRIMARY KEY, v STRING)
        JsonNode plain = MAPPER.readTree("{\"payload\": 5}");
        JsonNode withSchema = MAPPER.readTree("{\"payload\": {\"payload\": 5}, \"schema\": {\"fields\": [{\"field\": \"payload\", "
                + "\"optional\": false, \"type\": \"int64\"}], \"name\": \"messages.key\", \"optional\": false, \"type\": \"struct\"}}");
        // CREATE TABLE documents (payload STRING, schema STRING, PRIMARY KEY (payload, schema))
        JsonNode both = MAPPER.readTree("{\"payload\": \"a\", \"schema\": \"b\"}");

        assertThat(CockroachDBStreamingChangeEventSource.columnsOfMessageKey(plain)).isSameAs(plain);
        assertThat(CockroachDBStreamingChangeEventSource.columnsOfMessageKey(withSchema)).isEqualTo(plain);
        assertThat(CockroachDBStreamingChangeEventSource.columnsOfMessageKey(both)).isSameAs(both);
    }

    @Test
    void quotesStructuredIdentifierComponentsAndEscapesEmbeddedQuotes() {
        TableId table = new TableId("test.db", "stock-trading", "ord\"er");

        assertThat(CockroachDBStreamingChangeEventSource.quoteTableId(table))
                .isEqualTo("\"test.db\".\"stock-trading\".\"ord\"\"er\"");

        String query = source(baseConfig().build()).buildSinkChangefeedQuery(List.of(table), null, false);
        assertThat(query).contains("FOR TABLE \"test.db\".\"stock-trading\".\"ord\"\"er\" INTO");
    }

    @Test
    void parsesQuotedChangefeedDescriptionWithoutLosingIdentifierCharacters() {
        String description = "CREATE CHANGEFEED FOR TABLE \"test.db\".\"stock-trading\".\"ord\"\"er\", "
                + "TABLE \"test.db\".\"audit,log\".\"events\" INTO 'kafka://k' WITH OPTIONS (envelope = 'enriched')";

        assertThat(CockroachDBStreamingChangeEventSource.parseChangefeedTables(description))
                .containsExactly("test.db.stock-trading.ord\"er", "test.db.audit,log.events");
    }

    @Test
    void matchesQuotedChangefeedDescriptionToStructuredTableId() {
        String description = "CREATE CHANGEFEED FOR TABLE \"test.db\".\"stock-trading\".\"ord\"\"er\" "
                + "INTO 'kafka://k?topic_prefix=crdb.' WITH OPTIONS (envelope = 'enriched')";

        assertThat(CockroachDBStreamingChangeEventSource.descriptionCapturesTable(
                description, new TableId("test.db", "stock-trading", "ord\"er"))).isTrue();
        assertThat(CockroachDBStreamingChangeEventSource.descriptionCapturesTable(
                description, new TableId("test.db", "stock-trading", "other"))).isFalse();
    }

    @Test
    void matchesLiveSelectivelyQuotedDescriptionWithoutDatabaseComponent() {
        String description = "CREATE CHANGEFEED FOR TABLE \"stock-trading\".order INTO 'null:' "
                + "WITH OPTIONS (envelope = 'enriched')";

        assertThat(CockroachDBStreamingChangeEventSource.parseChangefeedTables(description))
                .containsExactly("stock-trading.order");
        assertThat(CockroachDBStreamingChangeEventSource.descriptionCapturesTable(
                description, new TableId("testdb", "stock-trading", "order"))).isTrue();
    }

    @Test
    public void shouldFindTablesTheJobCapturesBeyondTheIncludeList() {
        List<TableId> included = List.of(
                new TableId("testdb", "fdasbookdbo", "account"),
                new TableId("testdb", "fdasbookdbo", "journal"));
        assertThat(CockroachDBStreamingChangeEventSource.findExtraCapturedTables(
                "CREATE CHANGEFEED FOR TABLE fdasbookdbo.account, TABLE fdasbookdbo.journal, "
                        + "TABLE fdasbookdbo.tax_cost_basis INTO 'kafka://k' WITH OPTIONS (envelope = 'enriched')",
                included))
                .containsExactly("fdasbookdbo.tax_cost_basis");
    }

    @Test
    public void shouldFindNoExtrasWhenTheJobMatchesTheIncludeList() {
        List<TableId> included = List.of(
                new TableId("testdb", "fdasbookdbo", "account"),
                new TableId("testdb", "fdasbookdbo", "journal"));
        assertThat(CockroachDBStreamingChangeEventSource.findExtraCapturedTables(
                "CREATE CHANGEFEED FOR TABLE fdasbookdbo.account, TABLE fdasbookdbo.journal INTO 'kafka://k' "
                        + "WITH OPTIONS (envelope = 'enriched')",
                included))
                .isEmpty();
    }

    @Test
    public void shouldMatchIncludedTablesByQualifiedSuffix() {
        // The job description can carry database-qualified names while the include list uses
        // schema.table form; qualification differences are not extras.
        List<TableId> included = List.of(new TableId(null, "fdasbookdbo", "account"));
        assertThat(CockroachDBStreamingChangeEventSource.findExtraCapturedTables(
                "CREATE CHANGEFEED FOR TABLE prf1fdasbook.fdasbookdbo.account INTO 'kafka://k' "
                        + "WITH OPTIONS (envelope = 'enriched')",
                included))
                .isEmpty();
    }

    // ---------------------------------------------------------------------------------------
    // Schema refresh robustness (debezium/dbz#2322): a failed refresh must reconnect and
    // retry once, and a persistent failure must fail the task (retriable) instead of
    // silently skipping the event.
    // ---------------------------------------------------------------------------------------

    private Configuration refreshTestConfig() {
        return Configuration.create()
                .with("database.hostname", "localhost")
                .with("database.port", "26257")
                .with("database.user", "root")
                .with("database.dbname", "testdb")
                .with("topic.prefix", "crdb")
                .build();
    }

    @Test
    public void shouldReconnectAndRetryWhenSchemaRefreshFails() {
        TableId table = new TableId("testdb", "public", "orders");
        io.debezium.relational.Table refreshed = io.debezium.relational.Table.editor()
                .tableId(table)
                .addColumn(io.debezium.relational.Column.editor().name("id").type("INT8").create())
                .create();
        java.util.concurrent.atomic.AtomicInteger attempts = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicInteger reconnects = new java.util.concurrent.atomic.AtomicInteger();

        CockroachDBStreamingChangeEventSource source = new CockroachDBStreamingChangeEventSource(
                new CockroachDBConnectorConfig(refreshTestConfig()), null, null, null, null) {
            @Override
            io.debezium.relational.Table doRefreshTableSchema(TableId tableId) throws Exception {
                if (attempts.incrementAndGet() == 1) {
                    throw new java.sql.SQLException("An I/O error occurred while sending to the backend.", "08006");
                }
                return refreshed;
            }

            @Override
            void reconnectSchemaRefreshConnection() {
                reconnects.incrementAndGet();
            }
        };

        assertThat(source.refreshTableSchema(table)).isSameAs(refreshed);
        assertThat(attempts.get()).isEqualTo(2);
        assertThat(reconnects.get()).isEqualTo(1);
    }

    @Test
    public void shouldFailRetriablyWhenSchemaRefreshFailsAfterReconnect() {
        TableId table = new TableId("testdb", "public", "orders");
        CockroachDBStreamingChangeEventSource source = new CockroachDBStreamingChangeEventSource(
                new CockroachDBConnectorConfig(refreshTestConfig()), null, null, null, null) {
            @Override
            io.debezium.relational.Table doRefreshTableSchema(TableId tableId) throws Exception {
                throw new java.sql.SQLException("An I/O error occurred while sending to the backend.", "08006");
            }

            @Override
            void reconnectSchemaRefreshConnection() {
            }
        };

        // The failure must propagate (with the SQLException in the cause chain so the error
        // handler classifies it retriable) rather than being swallowed into a skipped event.
        Throwable thrown = org.assertj.core.api.Assertions.catchThrowable(() -> source.refreshTableSchema(table));
        assertThat(thrown).isNotNull();
        Throwable cause = thrown;
        boolean sqlInChain = false;
        while (cause != null) {
            if (cause instanceof java.sql.SQLException) {
                sqlInChain = true;
                break;
            }
            cause = cause.getCause();
        }
        assertThat(sqlInChain).as("SQLException must stay in the cause chain for retriable classification").isTrue();
    }

    // ---------------------------------------------------------------------------------------
    // Per-row commit timestamp emitted as source.ts_hlc (debezium/dbz#2919)
    // ---------------------------------------------------------------------------------------

    private static final String MVCC = "1747243394200039000.0000000000";

    private static String extractHlc(String payloadJson) throws Exception {
        return CockroachDBStreamingChangeEventSource.extractHlc(MAPPER.readTree(payloadJson));
    }

    @Test
    void extractsMvccTimestampFromSourceForCreateUpdateAndDelete() throws Exception {
        assertThat(extractHlc("{\"op\": \"c\", \"after\": {\"id\": 1}, "
                + "\"source\": {\"mvcc_timestamp\": \"" + MVCC + "\"}, \"ts_ns\": 1}")).isEqualTo(MVCC);
        assertThat(extractHlc("{\"op\": \"u\", \"after\": {\"id\": 1}, "
                + "\"source\": {\"mvcc_timestamp\": \"" + MVCC + "\"}, \"ts_ns\": 1}")).isEqualTo(MVCC);
        // Deletes carry after: null and, without diff, no before image.
        assertThat(extractHlc("{\"op\": \"d\", \"after\": null, "
                + "\"source\": {\"mvcc_timestamp\": \"" + MVCC + "\"}, \"ts_ns\": 1}")).isEqualTo(MVCC);
    }

    @Test
    void extractsMvccTimestampFromInitialScanRows() throws Exception {
        // Initial scan rows carry the row's MVCC timestamp, while ts_hlc from the updated option is the
        // scan time; mvcc_timestamp must win.
        assertThat(extractHlc("{\"op\": \"r\", \"after\": {\"id\": 1}, \"source\": {"
                + "\"mvcc_timestamp\": \"" + MVCC + "\", \"ts_hlc\": \"1747243399999999999.0000000000\"}}"))
                .isEqualTo(MVCC);
    }

    @Test
    void fallsBackToTsHlcFromUpdatedOption() throws Exception {
        assertThat(extractHlc("{\"op\": \"c\", \"after\": {\"id\": 1}, "
                + "\"source\": {\"ts_hlc\": \"" + MVCC + "\", \"ts_ns\": 1747243394200039000}}")).isEqualTo(MVCC);
    }

    @Test
    void returnsNullWhenNoCommitTimestampIsPresent() throws Exception {
        assertThat(extractHlc("{\"op\": \"c\", \"after\": {\"id\": 1}, \"source\": {\"table_name\": \"orders\"}}")).isNull();
        assertThat(extractHlc("{\"op\": \"c\", \"after\": {\"id\": 1}}")).isNull();
        assertThat(extractHlc("{\"op\": \"c\", \"source\": {\"mvcc_timestamp\": null}}")).isNull();
    }

    @Test
    void addsMvccTimestampOptionOnlyWhenEnabled() {
        List<TableId> tables = List.of(new TableId("testdb", "public", "orders"));
        assertThat(source(baseConfig().build()).buildSinkChangefeedQuery(tables, null, false))
                .doesNotContain("mvcc_timestamp");
        assertThat(source(baseConfig().with("cockroachdb.changefeed.include.mvcc.timestamp", "true").build())
                .buildSinkChangefeedQuery(tables, null, false))
                .contains(", mvcc_timestamp,");
    }

    @Test
    void skipsMvccTimestampOptionForInitialOnlySnapshot() {
        // CockroachDB rejects initial_scan='only' together with mvcc_timestamp.
        List<TableId> tables = List.of(new TableId("testdb", "public", "orders"));
        CockroachDBStreamingChangeEventSource source = source(baseConfig()
                .with("cockroachdb.changefeed.include.mvcc.timestamp", "true")
                .with("snapshot.mode", "initial_only")
                .build());
        assertThat(source.isMvccTimestampRequested()).isFalse();
        assertThat(source.buildSinkChangefeedQuery(tables, null, false))
                .contains("initial_scan = 'only'")
                .doesNotContain("mvcc_timestamp");
        assertThat(source.buildSinklessChangefeedQuery(tables, null, false))
                .contains("initial_scan = 'only'")
                .doesNotContain("mvcc_timestamp");
    }

    @Test
    void initialOnlyLeavesOutOptionsThatCockroachDbRejectsWithInitialScanOnly() {
        // CockroachDB rejects resolved, updated, diff, and mvcc_timestamp together with
        // initial_scan='only' (debezium/dbz#2966).
        List<TableId> tables = List.of(new TableId("testdb", "public", "orders"));
        CockroachDBStreamingChangeEventSource source = source(baseConfig()
                .with("snapshot.mode", "initial_only")
                .with("cockroachdb.changefeed.include.updated", "true")
                .with("cockroachdb.changefeed.include.diff", "true")
                .with("cockroachdb.changefeed.include.mvcc.timestamp", "true")
                .build());
        assertThat(withOptionNames(source.buildSinkChangefeedQuery(tables, null, false)))
                .containsExactly("full_table_name", "envelope", "enriched_properties", "initial_scan");
        assertThat(withOptionNames(source.buildSinklessChangefeedQuery(tables, null, false)))
                .containsExactly("envelope", "enriched_properties", "initial_scan");
    }

    @Test
    void otherSnapshotModesKeepResolvedUpdatedDiffAndMvccTimestamp() {
        List<TableId> tables = List.of(new TableId("testdb", "public", "orders"));
        CockroachDBStreamingChangeEventSource source = source(baseConfig()
                .with("snapshot.mode", "initial")
                .with("cockroachdb.changefeed.include.updated", "true")
                .with("cockroachdb.changefeed.include.diff", "true")
                .with("cockroachdb.changefeed.include.mvcc.timestamp", "true")
                .build());
        assertThat(withOptionNames(source.buildSinkChangefeedQuery(tables, null, false)))
                .containsExactly("full_table_name", "envelope", "enriched_properties", "updated", "diff", "mvcc_timestamp", "resolved",
                        "initial_scan");
    }

    private static List<String> withOptionNames(String query) {
        String options = query.substring(query.indexOf(" WITH ") + " WITH ".length());
        return Arrays.stream(options.split(", "))
                .map(option -> option.split("=", 2)[0].trim())
                .collect(Collectors.toList());
    }
}
