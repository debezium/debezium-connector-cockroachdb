/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.cockroachdb.CockroachDBSchema.DefinitionRead;
import io.debezium.data.Envelope;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.util.Clock;

/**
 * Tests which time the source block of an event carries (debezium/dbz#2925): the time of the row's change
 * that the changefeed sends with the event. Only an event without one has the time of the last resolved
 * timestamp.
 */
class CockroachDBSourceTimeTest {

    private static final TableId ORDERS = new TableId("testdb", "public", "orders");

    /** The last resolved timestamp, in nanoseconds. */
    private static final long RESOLVED = 1_700_000_000_000_000_000L;
    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final List<Struct> sourceBlocks = new ArrayList<>();
    private final List<Instant> metricTimes = new ArrayList<>();

    private CockroachDBStreamingChangeEventSource source;
    private CockroachDBOffsetContext offsetContext;
    private CockroachDBConnectorConfig config;
    private int events;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws Exception {
        final Table orders = Table.editor().tableId(ORDERS)
                .addColumn(Column.editor().name("id").type("INT8").jdbcType(Types.BIGINT).optional(false).create())
                .addColumn(Column.editor().name("name").type("STRING").jdbcType(Types.VARCHAR).optional(true).create())
                .setPrimaryKeyNames("id")
                .create();
        final CockroachDBSchema schema = mock(CockroachDBSchema.class);
        when(schema.tableFor(ORDERS)).thenReturn(orders);
        when(schema.definitionReadOf(ORDERS)).thenReturn(new DefinitionRead(new BigDecimal(RESOLVED + ".0000000000"), 0L));

        config = new CockroachDBConnectorConfig(Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "test")
                .with("database.hostname", "localhost")
                .with("database.user", "root")
                .with("database.dbname", "testdb")
                .with("cockroachdb.changefeed.sink.type", "kafka")
                .with("cockroachdb.changefeed.sink.uri", "kafka://kafka:9092")
                .build());
        offsetContext = new CockroachDBOffsetContext(config);
        // What a resolved timestamp does to the offsets.
        offsetContext.setTimestamp(instant(RESOLVED));

        final EventDispatcher<CockroachDBPartition, TableId> dispatcher = mock(EventDispatcher.class);
        final CockroachDBEventMetadataProvider metadata = new CockroachDBEventMetadataProvider();
        // The source block and the time for the metrics that an event has when it is dispatched.
        when(dispatcher.dispatchDataChangeEvent(any(), any(), any())).thenAnswer(call -> {
            sourceBlocks.add(offsetContext.getSourceInfo());
            metricTimes.add(metadata.getEventTimestamp(ORDERS, offsetContext, null, null));
            return true;
        });
        source = new CockroachDBStreamingChangeEventSource(config, dispatcher, schema, Clock.system(), null) {
            @Override
            Table doRefreshTableSchema(TableId tableId) {
                return orders;
            }
        };
    }

    @Test
    void emitsTheTimeOfTheUpdatedOption() throws Exception {
        final long changed = RESOLVED + 3 * SECOND + 123_456_789L;

        process("\"ts_hlc\":\"" + changed + ".0000000002\"");

        final Struct block = sourceBlocks.get(0);
        assertThat(block.getInt64("ts_ns")).isEqualTo(changed);
        assertThat(block.getInt64("ts_us")).isEqualTo(changed / 1_000L);
        assertThat(block.getInt64("ts_ms")).isEqualTo(changed / 1_000_000L);
    }

    @Test
    void emitsTheTimeOfEachEvent() throws Exception {
        process("\"ts_hlc\":\"" + (RESOLVED + SECOND) + ".0000000000\"");
        process("\"ts_hlc\":\"" + (RESOLVED + 2 * SECOND) + ".0000000000\"");
        process("\"ts_hlc\":\"" + (RESOLVED + SECOND + 1) + ".0000000000\"");

        assertThat(sourceBlocks).extracting(block -> block.getInt64("ts_ns"))
                .containsExactly(RESOLVED + SECOND, RESOLVED + 2 * SECOND, RESOLVED + SECOND + 1);
    }

    @Test
    void takesTheMvccTimestampForAnEventWithoutTheUpdatedTimestamp() throws Exception {
        process("\"mvcc_timestamp\":\"" + (RESOLVED + SECOND) + ".0000000000\"");

        assertThat(sourceBlocks.get(0).getInt64("ts_ns")).isEqualTo(RESOLVED + SECOND);
    }

    @Test
    void takesTheUpdatedTimestampWhenAnEventHasBoth() throws Exception {
        // The updated timestamp is the time of the event. The MVCC timestamp of the row can be older.
        process("\"ts_hlc\":\"" + (RESOLVED + SECOND) + ".0000000000\",\"mvcc_timestamp\":\"" + (RESOLVED - 500 * SECOND) + ".0000000000\"");

        assertThat(sourceBlocks.get(0).getInt64("ts_ns")).isEqualTo(RESOLVED + SECOND);
    }

    @Test
    void takesTheTimeOfTheScanForARowOfAScan() throws Exception {
        final JsonNode scanned = MAPPER.readTree("{\"source\":{\"ts_hlc\":\"" + (RESOLVED + SECOND) + ".0000000000\",\"mvcc_timestamp\":\""
                + (RESOLVED - 500 * SECOND) + ".0000000000\"}}");

        assertThat(CockroachDBStreamingChangeEventSource.timeOfRow(scanned, Envelope.Operation.READ)).isEqualTo(instant(RESOLVED + SECOND));
    }

    @Test
    void doesNotTakeTheMvccTimestampForARowOfAScan() throws Exception {
        // Without the updated timestamp the event has only the time at which the row was written.
        final JsonNode scanned = MAPPER.readTree("{\"source\":{\"mvcc_timestamp\":\"" + (RESOLVED - 500 * SECOND) + ".0000000000\"}}");

        assertThat(CockroachDBStreamingChangeEventSource.timeOfRow(scanned, Envelope.Operation.READ)).isNull();
        assertThat(CockroachDBStreamingChangeEventSource.timeOfRow(scanned, Envelope.Operation.CREATE)).isEqualTo(instant(RESOLVED - 500 * SECOND));
    }

    @Test
    void keepsTheTimeOfTheLastResolvedTimestampForAnEventWithoutATimestamp() throws Exception {
        process("\"ts_hlc\":\"" + (RESOLVED + SECOND) + ".0000000000\"");
        process("\"node_id\":1");

        assertThat(sourceBlocks.get(1).getInt64("ts_ns")).isEqualTo(RESOLVED);
        assertThat(sourceBlocks.get(1).getInt64("ts_ms")).isEqualTo(RESOLVED / 1_000_000L);
    }

    @Test
    void keepsTheTimeOfTheLastResolvedTimestampForATimestampThatItCannotRead() throws Exception {
        process("\"ts_hlc\":\"soon\"");
        process("\"ts_hlc\":\"\"");
        process("\"ts_hlc\":null");
        process("\"ts_hlc\":\"-5.0000000000\"");
        process("\"ts_hlc\":\"0.5\"");
        // More nanoseconds than the time of an event can hold.
        process("\"ts_hlc\":\"9223372036854775808.0000000000\"");
        // A value with an exponent, which the connector must not expand.
        process("\"ts_hlc\":\"1e500000000\"");
        process("\"ts_hlc\":\"1e-500000000\"");

        assertThat(sourceBlocks).hasSize(8);
        assertThat(sourceBlocks).extracting(block -> block.getInt64("ts_ns")).containsOnly(RESOLVED);
    }

    @Test
    void keepsTheStoredTimeAfterARestartForAnEventWithoutATimestamp() throws Exception {
        process("\"ts_hlc\":\"" + (RESOLVED + SECOND) + ".0000000000\"");
        // What a restart does: the connector continues with the offsets of the last event.
        offsetContext = new CockroachDBOffsetContext.Loader(config).load(offsetContext.getOffset());

        process("\"node_id\":1");

        assertThat(sourceBlocks.get(1).getInt64("ts_ms")).isEqualTo(RESOLVED / 1_000_000L);
    }

    @Test
    void leavesTheTimestampOfTheOffsetsToTheResolvedTimestamps() throws Exception {
        process("\"ts_hlc\":\"" + (RESOLVED + SECOND) + ".0000000000\"");

        assertThat(offsetContext.getTimestamp()).isEqualTo(instant(RESOLVED));
        assertThat(offsetContext.getOffset().get(CockroachDBOffsetContext.TIMESTAMP)).isEqualTo(RESOLVED / 1_000_000L);
    }

    @Test
    void givesTheMetricsTheTimeOfTheEvent() throws Exception {
        process("\"ts_hlc\":\"" + (RESOLVED + SECOND) + ".0000000000\"");
        process("\"node_id\":1");

        assertThat(metricTimes).containsExactly(instant(RESOLVED + SECOND), instant(RESOLVED));
    }

    // ---------------------------------------------------------------------------------------
    // source.resolved_ts (debezium/dbz#3270): the resolved timestamp that every captured table
    // has reached since the connector started.
    // ---------------------------------------------------------------------------------------

    @Test
    void carriesNoResolvedTimestampBeforeTheConnectorHasReceivedOne() throws Exception {
        process("\"ts_hlc\":\"" + (RESOLVED + SECOND) + ".0000000000\"");

        assertThat(sourceBlocks.get(0).getString("resolved_ts")).isNull();
    }

    @Test
    void carriesTheResolvedTimestampInTheEventsThatFollowIt() throws Exception {
        final String first = (RESOLVED + SECOND) + ".0000000000";
        final String second = (RESOLVED + 3 * SECOND) + ".0000000007";

        resolved(first);
        process("\"ts_hlc\":\"" + (RESOLVED + 2 * SECOND) + ".0000000000\"");
        process("\"ts_hlc\":\"" + (RESOLVED + 2 * SECOND + 1) + ".0000000000\"");
        resolved(second);
        process("\"ts_hlc\":\"" + (RESOLVED + 4 * SECOND) + ".0000000000\"");

        assertThat(sourceBlocks).extracting(block -> block.getString("resolved_ts")).containsExactly(first, first, second);
    }

    @Test
    void carriesNoResolvedTimestampAfterARestartUntilTheNextOne() throws Exception {
        final String before = (RESOLVED + SECOND) + ".0000000000";
        final String after = (RESOLVED + 5 * SECOND) + ".0000000000";
        resolved(before);
        process("\"ts_hlc\":\"" + (RESOLVED + 2 * SECOND) + ".0000000000\"");
        // What a restart does: the connector continues with the offsets of the last event. They hold the
        // resolved timestamp as the cursor. What every table has reached since this start is not known yet.
        offsetContext = new CockroachDBOffsetContext.Loader(config).load(offsetContext.getOffset());
        assertThat(offsetContext.getCursor()).isEqualTo(before);

        process("\"ts_hlc\":\"" + (RESOLVED + 3 * SECOND) + ".0000000000\"");
        resolved(after);
        process("\"ts_hlc\":\"" + (RESOLVED + 6 * SECOND) + ".0000000000\"");

        assertThat(sourceBlocks).extracting(block -> block.getString("resolved_ts")).containsExactly(before, null, after);
    }

    private void resolved(String timestamp) throws Exception {
        source.processChangefeedEvent(null, "{\"resolved\":\"" + timestamp + "\"}", ORDERS, offsetContext);
    }

    private void process(String sourceFields) throws Exception {
        events++;
        // A message key and a row of its own, so that no event counts as a copy of the one before it.
        final String event = "{\"after\":{\"id\":" + events + ",\"name\":\"n\"},\"op\":\"u\",\"source\":{" + sourceFields + "},\"ts_ns\":"
                + (RESOLVED + 60 * SECOND + events) + "}";
        source.processChangefeedEvent("{\"id\":" + events + "}", event, ORDERS, offsetContext);
    }

    private static Instant instant(long nanos) {
        return Instant.ofEpochSecond(nanos / SECOND, nanos % SECOND);
    }
}
