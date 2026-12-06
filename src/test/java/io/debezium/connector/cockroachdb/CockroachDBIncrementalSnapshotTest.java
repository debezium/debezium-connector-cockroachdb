/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

import java.sql.Types;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import io.debezium.config.Configuration;
import io.debezium.connector.cockroachdb.connection.CockroachDBConnection;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.notification.NotificationService;
import io.debezium.pipeline.source.snapshot.incremental.ChunkQueryBuilder;
import io.debezium.pipeline.source.snapshot.incremental.IncrementalSnapshotContext;
import io.debezium.pipeline.source.snapshot.incremental.SignalBasedIncrementalSnapshotContext;
import io.debezium.pipeline.source.spi.DataChangeEventListener;
import io.debezium.pipeline.source.spi.SnapshotProgressListener;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.util.Clock;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

/**
 * Unit tests for CockroachDB incremental snapshot support.
 *
 * @author Virag Tripathi
 */
public class CockroachDBIncrementalSnapshotTest {

    private static final TableId NOTES = new TableId("testdb", "public", "notes");

    private CockroachDBConnectorConfig createConfig(Map<String, String> overrides) {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "26257");
        props.put("database.user", "root");
        props.put("database.password", "");
        props.put("database.dbname", "testdb");
        props.put("topic.prefix", "test");
        props.put("database.server.name", "test");
        props.putAll(overrides);
        return new CockroachDBConnectorConfig(Configuration.from(props));
    }

    @Test
    public void shouldReturnEmptyWhenNoSignalCollectionConfigured() {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        assertThat(config.getSignalingDataCollectionIds()).isEmpty();
    }

    @Test
    public void shouldParseSignalDataCollection() {
        CockroachDBConnectorConfig config = createConfig(Map.of(
                "signal.data.collection", "testdb.public.debezium_signal"));
        assertThat(config.getSignalingDataCollectionIds()).isNotEmpty();
        assertThat(config.getSignalingDataCollectionIds().get(0)).isEqualTo("testdb.public.debezium_signal");
    }

    @Test
    public void shouldCreateIncrementalSnapshotContextInOffsetContext() {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext offsetContext = new CockroachDBOffsetContext(config);
        assertThat(offsetContext.getIncrementalSnapshotContext()).isNotNull();
    }

    @Test
    public void shouldLoadIncrementalSnapshotContextFromOffset() {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext.Loader loader = new CockroachDBOffsetContext.Loader(config);

        Map<String, Object> offset = new HashMap<>();
        offset.put("offset.cursor", "test-cursor");
        offset.put("offset.timestamp", "1234567890000");
        offset.put("snapshot_completed", "true");

        CockroachDBOffsetContext context = loader.load(offset);
        assertThat(context.getIncrementalSnapshotContext()).isNotNull();
        assertThat(context.getCursor()).isEqualTo("test-cursor");
    }

    @Test
    public void shouldPreserveIncrementalSnapshotContextAcrossConstructors() {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        IncrementalSnapshotContext<TableId> snapContext = new SignalBasedIncrementalSnapshotContext<>(false);

        CockroachDBOffsetContext context = new CockroachDBOffsetContext(
                config, "cursor", java.time.Instant.now(), snapContext);
        assertThat(context.getIncrementalSnapshotContext()).isSameAs(snapContext);
    }

    @Test
    public void shouldIdentifySnapshotRequestsOutsideFrozenChangefeedSet() {
        Set<TableId> captured = Set.of(
                new TableId("testdb", "public", "orders"),
                new TableId("testdb", "inventory", "products"));

        assertThat(CockroachDBSignalBasedIncrementalSnapshotChangeEventSource.findUncapturedDataCollections(
                captured,
                List.of("testdb\\.public\\.orders", "inventory\\.products", "testdb\\.public\\.late_.*")))
                .containsExactly("testdb\\.public\\.late_.*");
    }

    @Test
    public void shouldAcceptSnapshotRegexMatchingAtLeastOneCapturedTable() {
        Set<TableId> captured = Set.of(
                new TableId("testdb", "public", "orders_2025"),
                new TableId("testdb", "public", "orders_2026"));

        assertThat(CockroachDBSignalBasedIncrementalSnapshotChangeEventSource.findUncapturedDataCollections(
                captured, List.of("testdb\\.public\\.orders_.*")))
                .isEmpty();
    }

    @Test
    public void shouldTreatMalformedSnapshotRegexAsUncapturedAndWarn() {
        Logger logger = (Logger) LoggerFactory.getLogger(CockroachDBSignalBasedIncrementalSnapshotChangeEventSource.class);
        ListAppender<ILoggingEvent> warnings = new ListAppender<>();
        warnings.start();
        logger.addAppender(warnings);

        try {
            assertThat(CockroachDBSignalBasedIncrementalSnapshotChangeEventSource.findUncapturedDataCollections(
                    Set.of(new TableId("testdb", "public", "orders")), List.of("testdb\\.public\\.[")))
                    .containsExactly("testdb\\.public\\.[");
            assertThat(warnings.list)
                    .anySatisfy(event -> {
                        assertThat(event.getLevel()).isEqualTo(Level.WARN);
                        assertThat(event.getFormattedMessage())
                                .contains("malformed data collection pattern", "testdb\\.public\\.[", "treating it as uncaptured");
                    });
        }
        finally {
            logger.detachAppender(warnings);
            warnings.stop();
        }
    }

    // ---------------------------------------------------------------------------------------
    // Hidden key columns (debezium/dbz#3244): SELECT * leaves out the columns that
    // CockroachDB hides, and the primary key of a table without a declared one is the hidden
    // column rowid. A chunk without its key column could not be read, so the incremental
    // snapshot of such a table read nothing.
    // ---------------------------------------------------------------------------------------

    private static Table tableWithoutDeclaredPrimaryKey() {
        return Table.editor()
                .tableId(new TableId("testdb", "public", "notes"))
                .addColumn(Column.editor().name("id").type("INT8").jdbcType(Types.BIGINT).optional(true).create())
                .addColumn(Column.editor().name("text").type("STRING").jdbcType(Types.VARCHAR).optional(true).create())
                .addColumn(Column.editor().name("rowid").type("INT8").jdbcType(Types.BIGINT).optional(false).create())
                .setPrimaryKeyNames("rowid")
                .create();
    }

    @Test
    public void chunkQueriesNameTheColumnsOfTheTable() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            ChunkQueryBuilder<TableId> queries = connection.chunkQueryBuilder(config);
            IncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();

            assertThat(queries.buildChunkQuery(context, tableWithoutDeclaredPrimaryKey(), Optional.empty()))
                    .contains("(SELECT \"id\", \"text\", \"rowid\" FROM ")
                    .contains(" ORDER BY \"rowid\" LIMIT ");
            assertThat(queries.buildMaxPrimaryKeyQuery(context, tableWithoutDeclaredPrimaryKey(), Optional.empty()))
                    .contains("(SELECT \"rowid\" FROM ")
                    .contains(" ORDER BY \"rowid\" DESC LIMIT 1)");
        }
    }

    @Test
    public void chunkQueriesKeepTheKeyColumnsWhenColumnsAreFiltered() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of("column.exclude.list", ".*\\.notes\\.(text|rowid)"));
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            ChunkQueryBuilder<TableId> queries = connection.chunkQueryBuilder(config);
            IncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();

            assertThat(queries.buildChunkQuery(context, tableWithoutDeclaredPrimaryKey(), Optional.empty()))
                    .contains("(SELECT \"id\", \"rowid\" FROM ");
        }
    }

    // ---------------------------------------------------------------------------------------
    // Values and chunk bounds of an incremental snapshot (debezium/dbz#3243). A chunk
    // query returns every value as a changefeed event carries it, which is what to_json
    // returns, and the columns that bound the chunks a second time as text.
    // ---------------------------------------------------------------------------------------

    @Test
    public void chunkQueryReturnsTheValuesOfAChangefeedEventAndTheBoundsAsText() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            ChunkQueryBuilder<TableId> queries = connection.chunkQueryBuilder(config);
            IncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
            Table table = tableWithoutDeclaredPrimaryKey();
            String name = connection.quotedTableIdString(table.id());

            assertThat(queries.buildChunkQuery(context, table, Optional.empty()))
                    .isEqualTo("SELECT to_json(chunk.\"id\") AS \"id\", to_json(chunk.\"text\") AS \"text\", to_json(chunk.\"rowid\") AS \"rowid\", "
                            + "chunk.\"rowid\"::STRING AS \"rowid\" "
                            + "FROM (SELECT \"id\", \"text\", \"rowid\" FROM " + name + " ORDER BY \"rowid\" LIMIT 1024) AS chunk "
                            + "ORDER BY chunk.\"rowid\"");
        }
    }

    @Test
    public void maximumKeyQueryReturnsTheBoundsAsText() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            ChunkQueryBuilder<TableId> queries = connection.chunkQueryBuilder(config);
            IncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
            Table table = tableWithoutDeclaredPrimaryKey();
            String name = connection.quotedTableIdString(table.id());

            assertThat(queries.buildMaxPrimaryKeyQuery(context, table, Optional.empty()))
                    .isEqualTo("SELECT chunk.\"rowid\"::STRING AS \"rowid\" "
                            + "FROM (SELECT \"rowid\" FROM " + name + " ORDER BY \"rowid\" DESC LIMIT 1) AS chunk");
            assertThat(queries.buildMaxPrimaryKeyQuery(context, table, Optional.of("\"id\" > 5")))
                    .isEqualTo("SELECT chunk.\"rowid\"::STRING AS \"rowid\" "
                            + "FROM (SELECT \"rowid\" FROM " + name + " WHERE \"id\" > 5 ORDER BY \"rowid\" DESC LIMIT 1) AS chunk");
        }
    }

    @Test
    public void chunkQueryKeepsTheConditionsTheOrderAndTheLimitWithTheRows() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            ChunkQueryBuilder<TableId> queries = connection.chunkQueryBuilder(config);
            IncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
            Table table = regionalByRowTable();
            String name = connection.quotedTableIdString(table.id());
            // The position after a chunk and the maximum key are texts, as the queries return them.
            context.nextChunkPosition(new Object[]{ "us-east1", "5" });
            context.maximumKey(new Object[]{ "us-west1", "9" });

            String query = queries.buildChunkQuery(context, table, 10, Optional.of("\"v\" <> 'x'"));

            assertThat(query)
                    .startsWith("SELECT to_json(chunk.\"crdb_region\") AS \"crdb_region\", to_json(chunk.\"id\") AS \"id\", to_json(chunk.\"v\") AS \"v\", "
                            + "chunk.\"crdb_region\"::STRING AS \"crdb_region\", chunk.\"id\"::STRING AS \"id\" "
                            + "FROM (SELECT \"crdb_region\", \"id\", \"v\" FROM " + name + " WHERE ")
                    .endsWith(" AND \"v\" <> 'x' ORDER BY \"crdb_region\", \"id\" LIMIT 10) AS chunk ORDER BY chunk.\"crdb_region\", chunk.\"id\"");
            // The lower bound after the last row of the chunk before, and the upper bound of the table.
            assertThat(query.chars().filter(character -> character == '?').count()).isEqualTo(6);
        }
    }

    @Test
    public void chunkQueryReturnsABoundThatTheColumnFilterLeavesOutOnlyAsText() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of("column.exclude.list", ".*\\.notes\\.text"));
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            ChunkQueryBuilder<TableId> queries = connection.chunkQueryBuilder(config);
            IncrementalSnapshotContext<TableId> context = snapshotWithSurrogateKey("text");
            Table table = tableWithoutDeclaredPrimaryKey();
            String name = connection.quotedTableIdString(table.id());

            assertThat(queries.buildChunkQuery(context, table, Optional.empty()))
                    .isEqualTo("SELECT to_json(chunk.\"id\") AS \"id\", to_json(chunk.\"rowid\") AS \"rowid\", chunk.\"text\"::STRING AS \"text\" "
                            + "FROM (SELECT \"id\", \"rowid\", \"text\" FROM " + name + " ORDER BY \"text\" LIMIT 1024) AS chunk "
                            + "ORDER BY chunk.\"text\"");
            assertThat(queries.buildMaxPrimaryKeyQuery(context, table, Optional.empty()))
                    .isEqualTo("SELECT chunk.\"text\"::STRING AS \"text\" "
                            + "FROM (SELECT \"text\" FROM " + name + " ORDER BY \"text\" DESC LIMIT 1) AS chunk");
        }
    }

    @Test
    public void boundOfATimestampWithTimeZoneIsTheTextOfItsChangefeedValue() throws Exception {
        // CockroachDB fails to cast a TIMESTAMPTZ of a row to a string when it is infinity or -infinity.
        CockroachDBConnectorConfig config = createConfig(Map.of());
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            ChunkQueryBuilder<TableId> queries = connection.chunkQueryBuilder(config);
            IncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
            Table table = Table.editor()
                    .tableId(new TableId("testdb", "public", "events"))
                    .addColumn(Column.editor().name("at").type("timestamptz").jdbcType(Types.TIMESTAMP_WITH_TIMEZONE).optional(false).create())
                    .addColumn(Column.editor().name("seen").type("timestamp").jdbcType(Types.TIMESTAMP).optional(false).create())
                    .setPrimaryKeyNames("at", "seen")
                    .create();

            assertThat(queries.buildChunkQuery(context, table, Optional.empty()))
                    .contains(", to_json(chunk.\"at\")#>>'{}' AS \"at\", chunk.\"seen\"::STRING AS \"seen\" FROM (");
            assertThat(queries.buildMaxPrimaryKeyQuery(context, table, Optional.empty()))
                    .startsWith("SELECT to_json(chunk.\"at\")#>>'{}' AS \"at\", chunk.\"seen\"::STRING AS \"seen\" FROM (");
        }
    }

    // ---------------------------------------------------------------------------------------
    // The order of NULL (debezium/dbz#3245): CockroachDB orders NULL before every
    // value. A chunk that ends with NULL is followed by the rows that have a value.
    // ---------------------------------------------------------------------------------------

    @Test
    public void nullIsBeforeEveryValue() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            assertThat(connection.nullsSortLast()).contains(false);
        }
    }

    @Test
    public void chunkAfterARowWithNullReadsTheRowsThatHaveAValue() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            ChunkQueryBuilder<TableId> queries = connection.chunkQueryBuilder(config);
            IncrementalSnapshotContext<TableId> context = snapshotWithSurrogateKey("text");
            context.nextChunkPosition(new Object[]{ null });
            context.maximumKey(new Object[]{ "z" });

            assertThat(queries.buildChunkQuery(context, tableWithoutDeclaredPrimaryKey(), Optional.empty()))
                    .contains(" WHERE (\"text\" IS NOT NULL) AND NOT ")
                    .doesNotContain("1 = 0");
        }
    }

    @Test
    public void chunkAfterARowWithAValueDoesNotReadTheRowsWithNullAgain() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            ChunkQueryBuilder<TableId> queries = connection.chunkQueryBuilder(config);
            IncrementalSnapshotContext<TableId> context = snapshotWithSurrogateKey("text");
            context.nextChunkPosition(new Object[]{ "m" });
            context.maximumKey(new Object[]{ "z" });

            assertThat(queries.buildChunkQuery(context, tableWithoutDeclaredPrimaryKey(), Optional.empty()))
                    .contains(" WHERE ((\"text\" > ? AND \"text\" IS NOT NULL)) AND NOT ")
                    .doesNotContain("\"text\" > ? OR \"text\" IS NULL");
        }
    }

    // ---------------------------------------------------------------------------------------
    // A row that changes while the snapshot holds it (debezium/dbz#3260). CockroachDB orders the
    // events of one row and not the events of different rows, so the signal that opens the window of a chunk
    // can arrive after a change of a row of that chunk, and after the signal that closes the window.
    // ---------------------------------------------------------------------------------------

    @Test
    public void rowThatChangesBeforeTheSignalThatOpensTheWindowArrivesIsNotEmittedAsItWasRead() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        context.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(), "");
        context.startNewChunk();
        OffsetContext offsets = offsetsWith(context);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));
        snapshot.nextChunkHas(3L, 4L);

        // The window of the chunk before closes, and the snapshot reads the chunk with the rows 3 and 4.
        snapshot.closeWindow(null, context.currentChunkId() + "-close", offsets);
        // No signal of that chunk has arrived. This change of row 3 is one that the chunk query has not seen.
        snapshot.processMessage(null, NOTES, SnapshotUnderTest.keyOf(3L), offsets);

        assertThat(snapshot.keysToEmit()).containsExactly(4L);
    }

    @Test
    public void rowOfAnotherTableThatChangesLeavesTheRowsThatTheSnapshotHolds() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        context.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(), "");
        context.startNewChunk();
        OffsetContext offsets = offsetsWith(context);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));
        snapshot.nextChunkHas(3L, 4L);

        snapshot.closeWindow(null, context.currentChunkId() + "-close", offsets);
        // Another table has a row with the same key.
        snapshot.processMessage(null, new TableId("testdb", "public", "accounts"), SnapshotUnderTest.keyOf(3L), offsets);

        assertThat(snapshot.keysToEmit()).containsExactly(3L, 4L);
    }

    @Test
    public void chunkWithoutRowsOpensNoWindow() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        context.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(), "");
        context.startNewChunk();
        OffsetContext offsets = offsetsWith(context);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));

        snapshot.closeWindow(null, context.currentChunkId() + "-close", offsets);

        assertThat(snapshot.chunksRead).isEqualTo(1);
        assertThat(context.deduplicationNeeded()).isFalse();
    }

    private static OffsetContext offsetsWith(IncrementalSnapshotContext<TableId> context) {
        OffsetContext offsets = mock(OffsetContext.class);
        doReturn(context).when(offsets).getIncrementalSnapshotContext();
        return offsets;
    }

    /** The snapshot source without the queries of a chunk, and with a look at the rows that it has read. */
    private static final class SnapshotUnderTest extends CockroachDBSignalBasedIncrementalSnapshotChangeEventSource {

        private static final Schema KEY = SchemaBuilder.struct().field("id", Schema.INT64_SCHEMA).build();

        private int chunksRead;
        private long[] nextChunk = new long[0];

        @SuppressWarnings("unchecked")
        SnapshotUnderTest(CockroachDBConnectorConfig config) {
            super(config, mock(CockroachDBConnection.class), mock(EventDispatcher.class), mock(CockroachDBSchema.class), Clock.system(),
                    mock(SnapshotProgressListener.class), mock(DataChangeEventListener.class), mock(NotificationService.class), List.of(NOTES));
        }

        static Struct keyOf(long id) {
            return new Struct(KEY).put("id", id);
        }

        void hasRead(long id) {
            window.put(keyOf(id), new Object[]{ id, "text" });
        }

        List<Long> keysToEmit() {
            return window.keySet().stream().map(key -> key.getInt64("id")).collect(Collectors.toList());
        }

        /** The rows that the next read of a chunk returns. */
        void nextChunkHas(long... ids) {
            nextChunk = ids;
        }

        @Override
        void readRowsOfChunk(CockroachDBPartition partition, OffsetContext offsetContext) {
            chunksRead++;
            context.startNewChunk();
            for (long id : nextChunk) {
                hasRead(id);
            }
            nextChunk = new long[0];
        }
    }

    private static IncrementalSnapshotContext<TableId> snapshotWithSurrogateKey(String column) {
        SignalBasedIncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        context.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(), column);
        return context;
    }

    private static Table regionalByRowTable() {
        return Table.editor()
                .tableId(new TableId("testdb", "public", "accounts"))
                .addColumn(Column.editor().name("crdb_region").type("crdb_internal_region").jdbcType(Types.VARCHAR).optional(false).create())
                .addColumn(Column.editor().name("id").type("INT8").jdbcType(Types.BIGINT).optional(false).create())
                .addColumn(Column.editor().name("v").type("STRING").jdbcType(Types.VARCHAR).optional(true).create())
                .setPrimaryKeyNames("crdb_region", "id")
                .create();
    }
}
