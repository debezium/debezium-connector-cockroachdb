/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.sql.Types;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.cockroachdb.CockroachDBSchema.DefinitionRead;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.source.snapshot.incremental.IncrementalSnapshotChangeEventSource;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableEditor;
import io.debezium.relational.TableId;
import io.debezium.util.Clock;

/**
 * Tests when the streaming source reads the definition of a table again for an event that differs from it
 * (debezium/dbz#3256). A read is several catalog queries, and it is of no use for an event that is older than
 * the definition that the connector has.
 */
class CockroachDBDefinitionReadTest {

    private static final TableId ORDERS = new TableId("testdb", "public", "orders");

    /** The cluster time of the first read of the table definition, in nanoseconds. */
    private static final long READ = 1_700_000_000_000_000_000L;
    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);

    private final AtomicReference<Table> definition = new AtomicReference<>();
    private final AtomicReference<DefinitionRead> read = new AtomicReference<>();
    private final AtomicReference<Table> nextDefinition = new AtomicReference<>();
    private final AtomicLong nextReadAt = new AtomicLong();
    private final AtomicLong now = new AtomicLong(1_000_000L);
    private final AtomicInteger reads = new AtomicInteger();

    private EventDispatcher<CockroachDBPartition, TableId> dispatcher;
    private CockroachDBStreamingChangeEventSource source;
    private int events;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        definition.set(orders("id", "name"));
        read.set(new DefinitionRead(hlc(READ), now.get()));
        nextDefinition.set(null);
        nextReadAt.set(0);

        final CockroachDBSchema schema = mock(CockroachDBSchema.class);
        when(schema.tableFor(ORDERS)).thenAnswer(call -> definition.get());
        when(schema.definitionReadOf(ORDERS)).thenAnswer(call -> read.get());
        dispatcher = mock(EventDispatcher.class);

        final Configuration config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "test")
                .with("database.hostname", "localhost")
                .with("database.user", "root")
                .with("database.dbname", "testdb")
                .with("cockroachdb.changefeed.sink.type", "kafka")
                .with("cockroachdb.changefeed.sink.uri", "kafka://kafka:9092")
                .build();
        source = new CockroachDBStreamingChangeEventSource(new CockroachDBConnectorConfig(config), dispatcher, schema, Clock.system(), null) {
            @Override
            Table doRefreshTableSchema(TableId tableId) {
                reads.incrementAndGet();
                if (nextDefinition.get() != null) {
                    definition.set(nextDefinition.get());
                }
                // A read that does not say otherwise is one second later than the one before it.
                final long readAt = nextReadAt.get() != 0 ? nextReadAt.get() : read.get().clusterTime().longValue() + SECOND;
                read.set(new DefinitionRead(hlc(readAt), now.get()));
                return definition.get();
            }

            @Override
            long nanoTime() {
                return now.get();
            }
        };
    }

    @Test
    void readsTheDefinitionForAnEventThatIsNewerThanIt() throws Exception {
        nextDefinition.set(orders("id", "name", "email"));

        process(updated(READ + 1, "{\"id\":1,\"name\":\"a\",\"email\":\"a@b.c\"}"));
        process(updated(READ + 2, "{\"id\":1,\"name\":\"b\",\"email\":\"b@b.c\"}"));

        assertThat(reads.get()).isEqualTo(1);
        verifyEveryEventWasEmitted();
    }

    @Test
    void doesNotReadTheDefinitionForAFieldOfAnEventThatIsOlderThanIt() throws Exception {
        // The column x was dropped before the connector read the definition.
        for (int i = 0; i < 50; i++) {
            process(updated(READ - 50 + i, "{\"id\":1,\"name\":\"n" + i + "\",\"x\":\"old\"}"));
        }
        // An event of the moment of the read is no newer than the definition either.
        process(updated(READ, "{\"id\":1,\"name\":\"last\",\"x\":\"old\"}"));

        assertThat(reads.get()).isZero();
        verifyEveryEventWasEmitted();
    }

    @Test
    void doesNotReadTheDefinitionForARequiredColumnThatAnOlderEventDoesNotHave() throws Exception {
        // The column z was added, as NOT NULL, before the connector read the definition.
        definition.set(orders("id", "name", "z:required"));

        for (int i = 0; i < 50; i++) {
            process(updated(READ - 50 + i, "{\"id\":1,\"name\":\"n" + i + "\"}"));
        }

        assertThat(reads.get()).isZero();
        verifyEveryEventWasEmitted();
    }

    @Test
    void comparesTheLogicalPartOfTheTimestamps() throws Exception {
        nextDefinition.set(orders("id", "name", "email"));
        read.set(new DefinitionRead(new BigDecimal(READ + ".0000000005"), now.get()));

        process(event("\"ts_hlc\":\"" + READ + ".0000000005\"", READ, "{\"id\":1,\"name\":\"a\",\"x\":\"old\"}"));
        assertThat(reads.get()).isZero();

        process(event("\"ts_hlc\":\"" + READ + ".0000000006\"", READ, "{\"id\":1,\"name\":\"a\",\"email\":\"a@b.c\"}"));
        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    void readsTheDefinitionAgainForOlderEventsAfterAWhile() throws Exception {
        // A DROP COLUMN that fails or is cancelled gives the column back, and nothing in the events says so.
        final String event = updated(READ - 5, "{\"id\":1,\"name\":\"a\",\"x\":\"old\"}");

        process(event);
        now.addAndGet(CockroachDBStreamingChangeEventSource.DEFINITION_READ_INTERVAL_NANOS - 1);
        process(updated(READ - 4, "{\"id\":1,\"name\":\"b\",\"x\":\"old\"}"));
        assertThat(reads.get()).isZero();

        now.addAndGet(1);
        process(updated(READ - 3, "{\"id\":1,\"name\":\"c\",\"x\":\"old\"}"));
        assertThat(reads.get()).isEqualTo(1);

        // The definition is new again, and the events are older than it.
        process(updated(READ - 2, "{\"id\":1,\"name\":\"d\",\"x\":\"old\"}"));
        assertThat(reads.get()).isEqualTo(1);
        verifyEveryEventWasEmitted();
    }

    @Test
    void readsTheDefinitionOnceForTheEventsOfAColumnThatIsBeingDropped() throws Exception {
        // The connector has read the definition while DROP COLUMN x runs. CockroachDB lists the column no
        // longer, and a changefeed sends it as null until the backfill of the statement has ended.
        for (int i = 1; i <= 50; i++) {
            process(updated(READ + i * SECOND / 10, "{\"id\":1,\"name\":\"n" + i + "\",\"x\":null}"));
        }
        assertThat(reads.get()).isEqualTo(1);

        // The statement was cancelled: the column has its values again, and the catalog lists it.
        nextDefinition.set(orders("id", "name", "x"));
        process(updated(READ + 6 * SECOND, "{\"id\":1,\"name\":\"n51\",\"x\":\"back\"}"));
        process(updated(READ + 7 * SECOND, "{\"id\":1,\"name\":\"n52\",\"x\":\"back\"}"));

        assertThat(reads.get()).isEqualTo(2);
        verifyEveryEventWasEmitted();
    }

    @Test
    void readsTheDefinitionForEveryNewerEventThatItDoesNotExplain() throws Exception {
        // The node that answers the read can be behind the node that wrote the event. Such a read can miss
        // the column that the event has, so it says nothing about the next event.
        nextReadAt.set(READ + 1);
        process(updated(READ + 2, "{\"id\":1,\"name\":\"a\",\"email\":\"a@b.c\"}"));
        assertThat(reads.get()).isEqualTo(1);

        nextReadAt.set(READ + 5);
        nextDefinition.set(orders("id", "name", "email"));
        process(updated(READ + 3, "{\"id\":1,\"name\":\"b\",\"email\":\"b@b.c\"}"));
        assertThat(reads.get()).isEqualTo(2);

        process(updated(READ + 4, "{\"id\":1,\"name\":\"c\",\"email\":\"c@b.c\"}"));
        assertThat(reads.get()).isEqualTo(2);
        verifyEveryEventWasEmitted();
    }

    @Test
    void takesTheProcessingTimeOfAnEventWithoutTheUpdatedTimestamp() throws Exception {
        // A changefeed that an older version of the connector created has no updated option. Its events have
        // the time at which the changefeed processed them, which is later than the change of the row.
        final long margin = CockroachDBStreamingChangeEventSource.PROCESSING_TIME_MARGIN_NANOS;

        process(event("\"job_id\":\"1\"", READ - margin, "{\"id\":1,\"name\":\"a\",\"x\":\"old\"}"));
        assertThat(reads.get()).isZero();

        // The clocks of two nodes differ, so an event that was processed shortly before the read counts as
        // one that can be newer.
        nextReadAt.set(READ + 1);
        process(event("\"job_id\":\"1\"", READ - margin + 2, "{\"id\":1,\"name\":\"b\",\"x\":\"old\"}"));
        process(event("\"job_id\":\"1\"", READ - margin + 3, "{\"id\":1,\"name\":\"c\",\"x\":\"old\"}"));
        assertThat(reads.get()).isEqualTo(2);
    }

    @Test
    void doesNotTakeTheMvccTimestampForTheTimeOfTheEvent() throws Exception {
        // A row that a column backfill emits has the new columns and the MVCC timestamp of its last change.
        nextDefinition.set(orders("id", "name", "email"));

        process(event("\"mvcc_timestamp\":\"" + (READ - 100 * SECOND) + ".0000000000\"", READ + SECOND,
                "{\"id\":1,\"name\":\"a\",\"email\":\"a@b.c\"}"));

        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    void readsTheDefinitionForEveryEventWhenAnEventHasNoTime() throws Exception {
        nextReadAt.set(READ + SECOND);
        for (String time : new String[]{ "\"ts_ns\":\"" + (READ - 100 * SECOND) + "\"", "\"ts_ns\":1700000000000", "\"ts_ns\":0" }) {
            reads.set(0);
            final String event = "{\"after\":{\"id\":1,\"name\":\"a\",\"x\":\"old\"},\"op\":\"u\",\"source\":{\"job_id\":\"1\"}," + time + "}";
            process(event.replace("\"a\"", "\"a1\""));
            process(event.replace("\"a\"", "\"a2\""));
            assertThat(reads.get()).as(time).isEqualTo(2);
        }
    }

    @Test
    void readsTheDefinitionForEveryEventWhenTheTimeOfTheReadIsNotKnown() throws Exception {
        for (DefinitionRead unknown : new DefinitionRead[]{ null, new DefinitionRead(null, now.get()) }) {
            reads.set(0);
            read.set(unknown);
            source = sourceThatReadsWithoutATime(unknown);

            process(updated(READ - 5, "{\"id\":1,\"name\":\"a\",\"x\":\"old\"}"));
            process(updated(READ - 4, "{\"id\":1,\"name\":\"b\",\"x\":\"old\"}"));

            assertThat(reads.get()).isEqualTo(2);
        }
    }

    @Test
    void doesNotReadTheDefinitionForADeleteWithoutARowImage() throws Exception {
        definition.set(orders("id", "name", "z:required"));

        process("{\"after\":null,\"op\":\"d\",\"source\":{\"ts_hlc\":\"" + (READ + 1) + ".0000000000\"},\"ts_ns\":" + (READ + 1) + "}");

        assertThat(reads.get()).isZero();
    }

    // ---------------------------------------------------------------------------------------
    // An incremental snapshot of the table (debezium/dbz#3259): the rows that it has read
    // and not emitted yet have the columns of the definition that the connector had before.
    // ---------------------------------------------------------------------------------------

    @Test
    @SuppressWarnings("unchecked")
    void tellsTheIncrementalSnapshotThatTheDefinitionOfATableHasChanged() throws Exception {
        final IncrementalSnapshotChangeEventSource<CockroachDBPartition, TableId> snapshot = mock(IncrementalSnapshotChangeEventSource.class);
        when(dispatcher.getIncrementalSnapshotChangeEventSource()).thenReturn(snapshot);
        nextDefinition.set(orders("id", "name", "email"));

        process(updated(READ + 1, "{\"id\":1,\"name\":\"a\",\"email\":\"a@b.c\"}"));
        process(updated(READ + 2, "{\"id\":1,\"name\":\"b\",\"email\":\"b@b.c\"}"));

        // Once, and before the event that has the new column is emitted.
        final InOrder order = inOrder(snapshot, dispatcher);
        order.verify(snapshot).processSchemaChange(any(), any(), eq(ORDERS));
        order.verify(dispatcher, times(2)).dispatchDataChangeEvent(any(), any(), any());
        verify(snapshot, times(1)).processSchemaChange(any(), any(), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void doesNotTellTheIncrementalSnapshotAboutAReadThatFindsTheSameDefinition() throws Exception {
        final IncrementalSnapshotChangeEventSource<CockroachDBPartition, TableId> snapshot = mock(IncrementalSnapshotChangeEventSource.class);
        when(dispatcher.getIncrementalSnapshotChangeEventSource()).thenReturn(snapshot);

        // DROP COLUMN x runs: CockroachDB lists the column no longer and sends it as null.
        process(updated(READ + 1, "{\"id\":1,\"name\":\"a\",\"x\":null}"));

        assertThat(reads.get()).isEqualTo(1);
        verify(snapshot, never()).processSchemaChange(any(), any(), any());
        verifyEveryEventWasEmitted();
    }

    @Test
    @SuppressWarnings("unchecked")
    void doesNotTellTheIncrementalSnapshotAboutAnEventThatItEmitsWithTheDefinitionThatItHas() throws Exception {
        final IncrementalSnapshotChangeEventSource<CockroachDBPartition, TableId> snapshot = mock(IncrementalSnapshotChangeEventSource.class);
        when(dispatcher.getIncrementalSnapshotChangeEventSource()).thenReturn(snapshot);

        process(updated(READ - 5, "{\"id\":1,\"name\":\"a\",\"x\":\"old\"}"));
        process(updated(READ + 1, "{\"id\":1,\"name\":\"b\"}"));

        assertThat(reads.get()).isZero();
        verify(snapshot, never()).processSchemaChange(any(), any(), any());
    }

    private CockroachDBStreamingChangeEventSource sourceThatReadsWithoutATime(DefinitionRead unknown) {
        final CockroachDBSchema schema = mock(CockroachDBSchema.class);
        when(schema.tableFor(ORDERS)).thenAnswer(call -> definition.get());
        when(schema.definitionReadOf(ORDERS)).thenAnswer(call -> read.get());
        final Configuration config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "test")
                .with("database.hostname", "localhost")
                .with("database.user", "root")
                .with("database.dbname", "testdb")
                .with("cockroachdb.changefeed.sink.type", "kafka")
                .with("cockroachdb.changefeed.sink.uri", "kafka://kafka:9092")
                .build();
        return new CockroachDBStreamingChangeEventSource(new CockroachDBConnectorConfig(config), dispatcher, schema, Clock.system(), null) {
            @Override
            Table doRefreshTableSchema(TableId tableId) {
                reads.incrementAndGet();
                read.set(unknown);
                return definition.get();
            }

            @Override
            long nanoTime() {
                return now.get();
            }
        };
    }

    private void process(String event) throws Exception {
        events++;
        // A message key of its own, so that no event counts as a copy of the one before it.
        source.processChangefeedEvent("{\"id\":" + events + "}", event, ORDERS, mock(CockroachDBOffsetContext.class));
    }

    private void verifyEveryEventWasEmitted() throws Exception {
        verify(dispatcher, times(events)).dispatchDataChangeEvent(any(), any(), any());
    }

    /** An update with the timestamp of the updated option, which the changefeed processed a millisecond later. */
    private static String updated(long timestamp, String after) {
        return event("\"ts_hlc\":\"" + timestamp + ".0000000000\"", timestamp + 1_000_000L, after);
    }

    private static String event(String source, long processed, String after) {
        return "{\"after\":" + after + ",\"op\":\"u\",\"source\":{" + source + "},\"ts_ns\":" + processed + "}";
    }

    private static BigDecimal hlc(long nanos) {
        return new BigDecimal(nanos + ".0000000000");
    }

    private static Table orders(String... columns) {
        final TableEditor editor = Table.editor().tableId(ORDERS);
        for (String column : columns) {
            final String[] parts = column.split(":");
            final boolean required = "id".equals(parts[0]) || (parts.length > 1 && "required".equals(parts[1]));
            editor.addColumn(Column.editor()
                    .name(parts[0])
                    .type("id".equals(parts[0]) ? "INT8" : "STRING")
                    .jdbcType("id".equals(parts[0]) ? Types.BIGINT : Types.VARCHAR)
                    .optional(!required)
                    .create());
        }
        return editor.setPrimaryKeyNames("id").create();
    }
}
