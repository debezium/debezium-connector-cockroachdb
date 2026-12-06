/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import io.debezium.config.Configuration;
import io.debezium.connector.SnapshotRecord;
import io.debezium.connector.cockroachdb.connection.CockroachDBChunkQueryBuilder;
import io.debezium.connector.cockroachdb.connection.CockroachDBConnection;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.notification.NotificationService;
import io.debezium.pipeline.signal.SignalPayload;
import io.debezium.pipeline.signal.actions.snapshotting.AdditionalCondition;
import io.debezium.pipeline.signal.actions.snapshotting.SnapshotConfiguration;
import io.debezium.pipeline.source.snapshot.incremental.AbstractIncrementalSnapshotContext;
import io.debezium.pipeline.source.snapshot.incremental.ChunkQueryBuilder;
import io.debezium.pipeline.source.snapshot.incremental.DataCollection;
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
                    .isEqualTo("SELECT to_json(chunk.\"id\") AS \"id\", to_json(chunk.\"rowid\") AS \"rowid\", "
                            + "chunk.\"text\"::STRING AS \"text\", chunk.\"rowid\"::STRING AS \"rowid\" "
                            + "FROM (SELECT \"id\", \"rowid\", \"text\" FROM " + name + " ORDER BY \"text\", \"rowid\" LIMIT 1024) AS chunk "
                            + "ORDER BY chunk.\"text\", chunk.\"rowid\"");
            assertThat(queries.buildMaxPrimaryKeyQuery(context, table, Optional.empty()))
                    .isEqualTo("SELECT chunk.\"text\"::STRING AS \"text\", chunk.\"rowid\"::STRING AS \"rowid\" "
                            + "FROM (SELECT \"text\", \"rowid\" FROM " + name + " ORDER BY \"text\" DESC, \"rowid\" DESC LIMIT 1) AS chunk");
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
            context.nextChunkPosition(new Object[]{ null, "7" });
            context.maximumKey(new Object[]{ "z", "9" });

            assertThat(queries.buildChunkQuery(context, tableWithoutDeclaredPrimaryKey(), Optional.empty()))
                    .contains(" WHERE ((\"text\" IS NOT NULL) OR (\"text\" IS NULL AND \"rowid\" > ?)) AND NOT ")
                    .doesNotContain("1 = 0");
        }
    }

    @Test
    public void chunkAfterARowWithAValueDoesNotReadTheRowsWithNullAgain() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            ChunkQueryBuilder<TableId> queries = connection.chunkQueryBuilder(config);
            IncrementalSnapshotContext<TableId> context = snapshotWithSurrogateKey("text");
            context.nextChunkPosition(new Object[]{ "m", "7" });
            context.maximumKey(new Object[]{ "z", "9" });

            assertThat(queries.buildChunkQuery(context, tableWithoutDeclaredPrimaryKey(), Optional.empty()))
                    .contains(" WHERE (((\"text\" > ? AND \"text\" IS NOT NULL)) OR (\"text\" = ? AND \"rowid\" > ?)) AND NOT ")
                    .doesNotContain("\"text\" > ? OR \"text\" IS NULL");
        }
    }

    // ---------------------------------------------------------------------------------------
    // Rows that share a value of the columns that order the chunks (debezium/dbz#3261): a
    // surrogate key or a custom message key that is not unique, or that is NULL in several rows.
    // The columns of the primary key order such rows, so that a chunk always starts after the
    // last row of the chunk before it.
    // ---------------------------------------------------------------------------------------

    @Test
    public void chunksOfASurrogateKeyAreOrderedByThePrimaryKeyAsWell() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            ChunkQueryBuilder<TableId> queries = connection.chunkQueryBuilder(config);
            IncrementalSnapshotContext<TableId> context = snapshotWithSurrogateKey("text");
            Table table = tableWithoutDeclaredPrimaryKey();
            String name = connection.quotedTableIdString(table.id());

            assertThat(queries.getQueryColumns(context, table)).extracting(Column::name).containsExactly("text", "rowid");
            assertThat(queries.buildChunkQuery(context, table, Optional.empty()))
                    .isEqualTo("SELECT to_json(chunk.\"id\") AS \"id\", to_json(chunk.\"text\") AS \"text\", to_json(chunk.\"rowid\") AS \"rowid\", "
                            + "chunk.\"text\"::STRING AS \"text\", chunk.\"rowid\"::STRING AS \"rowid\" "
                            + "FROM (SELECT \"id\", \"text\", \"rowid\" FROM " + name + " ORDER BY \"text\", \"rowid\" LIMIT 1024) AS chunk "
                            + "ORDER BY chunk.\"text\", chunk.\"rowid\"");
            assertThat(queries.buildMaxPrimaryKeyQuery(context, table, Optional.empty()))
                    .isEqualTo("SELECT chunk.\"text\"::STRING AS \"text\", chunk.\"rowid\"::STRING AS \"rowid\" "
                            + "FROM (SELECT \"text\", \"rowid\" FROM " + name + " ORDER BY \"text\" DESC, \"rowid\" DESC LIMIT 1) AS chunk");
        }
    }

    @Test
    public void chunksOfACustomMessageKeyAreOrderedByThePrimaryKeyAsWell() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of("message.key.columns", "testdb.public.notes:text"));
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            ChunkQueryBuilder<TableId> queries = connection.chunkQueryBuilder(config);
            IncrementalSnapshotContext<TableId> context = snapshotWithSurrogateKey("");
            Table table = tableWithoutDeclaredPrimaryKey();

            assertThat(queries.getQueryColumns(context, table)).extracting(Column::name).containsExactly("text", "rowid");
            assertThat(queries.buildChunkQuery(context, table, Optional.empty()))
                    .contains(" ORDER BY \"text\", \"rowid\" LIMIT 1024) AS chunk ORDER BY chunk.\"text\", chunk.\"rowid\"");
        }
    }

    @Test
    public void chunksOfAKeyWithSomeColumnsOfThePrimaryKeyGetTheOtherOnes() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of("message.key.columns", "testdb.public.accounts:id,v"));
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            ChunkQueryBuilder<TableId> queries = connection.chunkQueryBuilder(config);
            IncrementalSnapshotContext<TableId> context = snapshotWithSurrogateKey("");

            assertThat(queries.getQueryColumns(context, regionalByRowTable())).extracting(Column::name).containsExactly("id", "v", "crdb_region");
        }
    }

    @Test
    public void chunksOfThePrimaryKeyAreOrderedByItAlone() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            ChunkQueryBuilder<TableId> queries = connection.chunkQueryBuilder(config);
            IncrementalSnapshotContext<TableId> context = snapshotWithSurrogateKey("");

            assertThat(queries.getQueryColumns(context, regionalByRowTable())).extracting(Column::name).containsExactly("crdb_region", "id");
            assertThat(queries.getQueryColumns(context, tableWithoutDeclaredPrimaryKey())).extracting(Column::name).containsExactly("rowid");
        }
    }

    // ---------------------------------------------------------------------------------------
    // A table that gets another definition while its incremental snapshot runs
    // (debezium/dbz#3259). A row that the snapshot has read and not emitted yet has its
    // values in the order of the columns that the table had when the chunk was read.
    // ---------------------------------------------------------------------------------------

    @Test
    public void snapshotReadsTheChunkAgainWhenTheDefinitionOfItsTableHasChanged() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        context.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(), "");
        // The chunk before ended with row 2, which a change has dropped, so the last row that the snapshot has
        // emitted is row 1. The window of that chunk closes, and the snapshot reads the chunk with the rows 3
        // and 4. The signal that opens the window of that chunk has not arrived yet.
        context.startNewChunk();
        context.sendEvent(new Object[]{ "1" });
        context.nextChunkPosition(new Object[]{ "2" });
        OffsetContext offsets = offsetsWith(context);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));
        snapshot.nextChunkHas(3L, 4L);
        snapshot.closeWindow(null, context.currentChunkId() + "-close", offsets);

        snapshot.nextChunkHas(3L, 4L);
        snapshot.processSchemaChange(null, offsets, NOTES);

        // The chunk that it reads again starts where the chunk started whose rows it held, and the rows to
        // emit are the ones of the second read.
        assertThat(snapshot.startsOfChunks).containsExactly("2", "2");
        assertThat(snapshot.keysToEmit()).containsExactly(3L, 4L);
        assertThat(snapshot.readsOfRowsToEmit()).containsExactly(2, 2);
    }

    @Test
    public void snapshotThatHasEmittedNoRowSinceTheConnectorStartedReadsTheChunkAgainFromWhereItStarted() throws Exception {
        // The offsets of a snapshot that had emitted the rows up to 40 when the connector stopped.
        SignalBasedIncrementalSnapshotContext<TableId> stopped = new SignalBasedIncrementalSnapshotContext<>();
        stopped.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(), "");
        stopped.maximumKey(new Object[]{ "99" });
        stopped.sendEvent(new Object[]{ "40" });
        IncrementalSnapshotContext<TableId> context = SignalBasedIncrementalSnapshotContext.load(stopped.store(new HashMap<>()));
        OffsetContext offsets = offsetsWith(context);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));
        // The connector starts, and the snapshot reads the chunk after row 40.
        snapshot.nextChunkHas(41L, 42L);
        snapshot.init(null, offsets);

        snapshot.nextChunkHas(41L, 42L);
        snapshot.processSchemaChange(null, offsets, NOTES);

        // Not from the start of the table: the rows up to 40 are not to be read again, although the snapshot
        // has emitted no row since the connector started.
        assertThat(snapshot.startsOfChunks).containsExactly("40", "40");
        assertThat(snapshot.readsOfRowsToEmit()).containsExactly(2, 2);
    }

    @Test
    public void snapshotReadsTheFirstChunkOfTheNextTableAgainFromTheStartOfThatTable() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        context.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.accounts", "testdb.public.notes"), List.of(), "");
        // The last chunk of the table before ended at row 9. The read after it finds no more rows of that
        // table and goes on to the first chunk of the next one.
        context.startNewChunk();
        context.sendEvent(new Object[]{ "9" });
        context.nextChunkPosition(new Object[]{ "9" });
        OffsetContext offsets = offsetsWith(context);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));
        snapshot.nextChunkIsOfTheNextTable(1L, 2L);
        snapshot.closeWindow(null, context.currentChunkId() + "-close", offsets);

        snapshot.nextChunkHas(1L, 2L);
        snapshot.processSchemaChange(null, offsets, NOTES);

        assertThat(snapshot.startsOfChunks).containsExactly("start", "start");
        assertThat(snapshot.readsOfRowsToEmit()).containsExactly(2, 2);
    }

    @Test
    public void snapshotReadsTheChunkAgainAlsoWhenItsWindowIsOpen() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        context.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(), "");
        context.startNewChunk();
        context.openWindow(context.currentChunkId());
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));
        snapshot.hasRead(1L);

        snapshot.processSchemaChange(null, offsetsWith(context), NOTES);

        assertThat(snapshot.rowsToEmit()).isZero();
        assertThat(snapshot.chunksRead).isEqualTo(1);
        assertThat(context.deduplicationNeeded()).isFalse();
    }

    @Test
    public void snapshotWithoutRowsToEmitReadsNoChunkAgain() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        context.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(), "");
        context.nextChunkPosition(new Object[]{ "4" });
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));

        snapshot.processSchemaChange(null, offsetsWith(context), NOTES);

        // The next chunk is read with the definition that the table has by then.
        assertThat(snapshot.chunksRead).isZero();
        assertThat(context.chunkEndPosititon()).containsExactly("4");
    }

    @Test
    public void snapshotKeepsItsRowsWhenTheDefinitionOfAnotherTableHasChanged() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        context.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(), "");
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));
        snapshot.hasRead(1L);

        snapshot.processSchemaChange(null, offsetsWith(context), new TableId("testdb", "public", "accounts"));
        snapshot.processSchemaChange(null, offsetsWith(context), null);

        assertThat(snapshot.rowsToEmit()).isEqualTo(1);
        assertThat(snapshot.chunksRead).isZero();
    }

    @Test
    public void changedDefinitionWithoutASnapshotIsIgnored() throws Exception {
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));

        snapshot.processSchemaChange(null, offsetsWith(new SignalBasedIncrementalSnapshotContext<>()), NOTES);

        assertThat(snapshot.chunksRead).isZero();
    }

    // ---------------------------------------------------------------------------------------
    // A changefeed that does not start at a cursor of the offsets while the snapshot holds a
    // chunk (debezium/dbz#3262). The signals of that chunk were written before the changefeed
    // started, so it does not deliver them, and the window of the chunk would never close.
    // ---------------------------------------------------------------------------------------

    @Test
    public void snapshotReadsTheChunkAgainThatItHadReadBeforeAChangefeedWithoutACursorStarted() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = snapshotThatHasEmittedTheRowsUpTo2();
        OffsetContext offsets = offsetsWith(context);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));
        snapshot.nextChunkHas(3L, 4L);
        snapshot.closeWindow(null, context.currentChunkId() + "-close", offsets);
        final String chunkBefore = context.currentChunkId();

        snapshot.changefeedStartedWithoutCursor();
        snapshot.nextChunkHas(3L, 4L);
        snapshot.resolvedTimestampArrived(null, offsets);

        // The chunk that it reads again starts where the chunk started whose rows it held, and it has
        // other signals than that chunk.
        assertThat(snapshot.startsOfChunks).containsExactly("2", "2");
        assertThat(snapshot.keysToEmit()).containsExactly(3L, 4L);
        assertThat(snapshot.readsOfRowsToEmit()).containsExactly(2, 2);
        assertThat(context.currentChunkId()).isNotEqualTo(chunkBefore);
        assertThat(context.deduplicationNeeded()).isTrue();

        // The next resolved timestamp finds the chunk of the second read.
        snapshot.resolvedTimestampArrived(null, offsets);
        assertThat(snapshot.chunksRead).isEqualTo(2);
    }

    @Test
    public void snapshotReadsTheChunkAgainAlsoWhenChangesHaveDroppedAllOfItsRows() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = snapshotThatHasEmittedTheRowsUpTo2();
        OffsetContext offsets = offsetsWith(context);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));
        snapshot.nextChunkHas(3L, 4L);
        snapshot.closeWindow(null, context.currentChunkId() + "-close", offsets);
        // The rows of an initial scan are such changes.
        snapshot.changeHasDropped(3L);
        snapshot.changeHasDropped(4L);

        snapshot.changefeedStartedWithoutCursor();
        snapshot.nextChunkHas(3L, 4L);
        snapshot.resolvedTimestampArrived(null, offsets);

        // The window of the chunk was open, and no signal would have closed it.
        assertThat(snapshot.startsOfChunks).containsExactly("2", "2");
        assertThat(snapshot.keysToEmit()).containsExactly(3L, 4L);
    }

    @Test
    public void snapshotKeepsTheChunkThatItHasReadAfterTheChangefeedStarted() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = snapshotThatHasEmittedTheRowsUpTo2();
        OffsetContext offsets = offsetsWith(context);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));
        snapshot.nextChunkHas(3L, 4L);
        snapshot.closeWindow(null, context.currentChunkId() + "-close", offsets);
        snapshot.changefeedStartedWithoutCursor();
        // Another changefeed, which the connector has not started again, delivers the signals of the chunk.
        // Changes have dropped its rows. Its window closes, and the snapshot reads the next chunk.
        snapshot.changeHasDropped(3L);
        snapshot.changeHasDropped(4L);
        snapshot.nextChunkHas(5L, 6L);
        snapshot.closeWindow(null, context.currentChunkId() + "-close", offsets);

        snapshot.resolvedTimestampArrived(null, offsets);

        assertThat(snapshot.startsOfChunks).containsExactly("2", "4");
        assertThat(snapshot.keysToEmit()).containsExactly(5L, 6L);
        assertThat(snapshot.readsOfRowsToEmit()).containsExactly(2, 2);
    }

    @Test
    public void snapshotThatStartsAfterTheChangefeedReadsNoChunkAgain() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        OffsetContext offsets = offsetsWith(context);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));
        snapshot.changefeedStartedWithoutCursor();
        context.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(), "");
        context.startNewChunk();
        snapshot.nextChunkHas(1L, 2L);
        snapshot.closeWindow(null, context.currentChunkId() + "-close", offsets);

        snapshot.resolvedTimestampArrived(null, offsets);

        assertThat(snapshot.chunksRead).isEqualTo(1);
        assertThat(snapshot.keysToEmit()).containsExactly(1L, 2L);
    }

    @Test
    public void snapshotThatIsPausedReadsItsChunkAgainWhenItResumes() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = snapshotThatHasEmittedTheRowsUpTo2();
        OffsetContext offsets = offsetsWith(context);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));
        snapshot.nextChunkHas(3L, 4L);
        snapshot.closeWindow(null, context.currentChunkId() + "-close", offsets);
        snapshot.changefeedStartedWithoutCursor();
        context.pauseSnapshot();

        snapshot.resolvedTimestampArrived(null, offsets);

        // A snapshot that is paused reads no chunk.
        assertThat(snapshot.chunksRead).isEqualTo(1);
        assertThat(snapshot.keysToEmit()).containsExactly(3L, 4L);

        snapshot.nextChunkHas(3L, 4L);
        snapshot.resumeSnapshot(null, offsets);

        // It drops the rows that it held, and the chunk that it reads starts where their chunk started.
        assertThat(snapshot.startsOfChunks).containsExactly("2", "2");
        assertThat(snapshot.keysToEmit()).containsExactly(3L, 4L);
        assertThat(snapshot.readsOfRowsToEmit()).containsExactly(2, 2);

        // The next resolved timestamp finds the chunk of that read.
        snapshot.resolvedTimestampArrived(null, offsets);
        assertThat(snapshot.chunksRead).isEqualTo(2);
    }

    @Test
    public void snapshotThatResumesWithRowsOfAChunkReadsThatChunkAgain() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = snapshotThatHasEmittedTheRowsUpTo2();
        OffsetContext offsets = offsetsWith(context);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));
        snapshot.nextChunkHas(3L, 4L);
        snapshot.closeWindow(null, context.currentChunkId() + "-close", offsets);
        // The signal that closes the window of the chunk has not arrived when the snapshot pauses and resumes.
        context.pauseSnapshot();

        snapshot.nextChunkHas(3L, 4L);
        snapshot.resumeSnapshot(null, offsets);

        // A read of the next chunk would add its rows to the rows that the snapshot holds, and the snapshot
        // would know the start of the second chunk only.
        assertThat(snapshot.startsOfChunks).containsExactly("2", "2");
        assertThat(snapshot.keysToEmit()).containsExactly(3L, 4L);
        assertThat(snapshot.readsOfRowsToEmit()).containsExactly(2, 2);
    }

    @Test
    public void snapshotReadsTheChunkAgainFromItsStartWhenAChangeHasDroppedTheLastRowBeforeIt() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        context.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(), "");
        context.startNewChunk();
        // The chunk before ended with row 2, and a change has dropped that row: row 1 is the last one that the
        // snapshot has emitted.
        context.sendEvent(new Object[]{ "1" });
        context.nextChunkPosition(new Object[]{ "2" });
        OffsetContext offsets = offsetsWith(context);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));
        snapshot.nextChunkHas(3L, 4L);
        snapshot.closeWindow(null, context.currentChunkId() + "-close", offsets);

        snapshot.changefeedStartedWithoutCursor();
        snapshot.nextChunkHas(3L, 4L);
        snapshot.resolvedTimestampArrived(null, offsets);

        assertThat(snapshot.startsOfChunks).containsExactly("2", "2");
        assertThat(snapshot.keysToEmit()).containsExactly(3L, 4L);
    }

    @Test
    public void snapshotReadsAnotherTableThanTheOneOfItsChunkFromWhereTheSnapshotOfThatTableIs() throws Exception {
        SignalBasedIncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        context.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.accounts", "testdb.public.notes"), List.of(), "");
        context.startNewChunk();
        context.sendEvent(new Object[]{ "2" });
        context.nextChunkPosition(new Object[]{ "2" });
        OffsetContext offsets = offsetsWith(context);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(createConfig(Map.of()));
        snapshot.nextChunkHas(3L, 4L);
        snapshot.closeWindow(null, context.currentChunkId() + "-close", offsets);
        snapshot.changefeedStartedWithoutCursor();
        // The snapshot has gone on to the next table, of which it has read no row.
        snapshot.goesOnToTheNextTable();

        snapshot.nextChunkHas(1L, 2L);
        snapshot.resolvedTimestampArrived(null, offsets);

        // The start of the chunk that it held is a row of the table before.
        assertThat(snapshot.startsOfChunks).containsExactly("2", "start");
        assertThat(snapshot.keysToEmit()).containsExactly(1L, 2L);
    }

    private static SignalBasedIncrementalSnapshotContext<TableId> snapshotThatHasEmittedTheRowsUpTo2() {
        SignalBasedIncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        context.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(), "");
        context.startNewChunk();
        context.sendEvent(new Object[]{ "2" });
        context.nextChunkPosition(new Object[]{ "2" });
        return context;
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

    // ---------------------------------------------------------------------------------------
    // An incremental snapshot across a restart of the connector (debezium/dbz#3262). The offsets
    // have the tables of the snapshot, the last row that it has emitted and the last key of the
    // current table, and the connector continues the snapshot from them.
    // ---------------------------------------------------------------------------------------

    @Test
    public void offsetsHaveTheStateOfARunningIncrementalSnapshot() {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext stopped = offsetsOfASnapshotThatHasEmittedTheRowsUpTo40(config);

        IncrementalSnapshotContext<TableId> snapshot = snapshotOf(afterARestart(config, stopped));

        assertThat(snapshot.snapshotRunning()).isTrue();
        assertThat(snapshot.getDataCollections()).extracting(DataCollection::getId).containsExactly(NOTES, ACCOUNTS);
        assertThat(snapshot.getDataCollections()).extracting(table -> table.getCorrelationId().orElse(null)).containsOnly("signal-1");
        assertThat(snapshot.chunkEndPosititon()).containsExactly("40");
        assertThat(snapshot.maximumKey().orElse(null)).containsExactly("99");
    }

    @Test
    public void offsetsKeepTheConditionAndTheSurrogateKeyOfTheSignal() {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext stopped = new CockroachDBOffsetContext(config);
        AdditionalCondition condition = AdditionalCondition.AdditionalConditionBuilder.builder()
                .dataCollection(Pattern.compile("testdb\\.public\\.notes")).filter("id > 5").build();
        snapshotOf(stopped).addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(condition), "text");

        DataCollection<TableId> table = snapshotOf(afterARestart(config, stopped)).currentDataCollectionId();

        assertThat(table.getId()).isEqualTo(NOTES);
        assertThat(table.getAdditionalCondition().orElse(null)).contains("id > 5");
        assertThat(table.getSurrogateKey()).contains("text");
    }

    @Test
    public void offsetsHaveNoStateOfAnIncrementalSnapshotThatHasEnded() {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext offsets = offsetsOfASnapshotThatHasEmittedTheRowsUpTo40(config);
        assertThat(offsets.getOffset().keySet()).anyMatch(CockroachDBIncrementalSnapshotTest::isOfAnIncrementalSnapshot);

        // The snapshot reads both tables to their end.
        snapshotOf(offsets).nextDataCollection();
        snapshotOf(offsets).nextDataCollection();

        assertThat(offsets.getOffset().keySet()).noneMatch(CockroachDBIncrementalSnapshotTest::isOfAnIncrementalSnapshot);
        assertThat(snapshotOf(afterARestart(config, offsets)).snapshotRunning()).isFalse();
    }

    @Test
    public void offsetsOfARowOfTheInitialScanHaveTheStateOfTheIncrementalSnapshot() {
        // The initial scan of a changefeed is part of the stream. A signal that arrives during it starts an
        // incremental snapshot, and the rows of the scan that follow are records like every other one.
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext offsets = offsetsOfASnapshotThatHasEmittedTheRowsUpTo40(config);
        offsets.markSnapshotRecord(SnapshotRecord.TRUE);

        assertThat(snapshotOf(afterARestart(config, offsets)).snapshotRunning()).isTrue();
    }

    @Test
    public void snapshotContinuesAfterARestartWithTheRowsAfterTheLastOneThatItHasEmitted() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext offsets = afterARestart(config, offsetsOfASnapshotThatHasEmittedTheRowsUpTo40(config));
        SnapshotUnderTest snapshot = new SnapshotUnderTest(config, tableWithoutDeclaredPrimaryKey());
        snapshot.nextChunkHas(41L, 42L);

        snapshot.init(null, offsets);

        assertThat(snapshot.startsOfChunks).containsExactly("40");
        assertThat(snapshot.keysToEmit()).containsExactly(41L, 42L);
        assertThat(snapshotOf(offsets).maximumKey().orElse(null)).containsExactly("99");
        // A change of one of these rows that arrives from now on drops the row.
        assertThat(snapshotOf(offsets).deduplicationNeeded()).isTrue();
    }

    @Test
    public void offsetsKeepTheLastRowOfTheSnapshotAfterARestartUntilTheSnapshotEmitsTheNextOne() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext offsets = afterARestart(config, offsetsOfASnapshotThatHasEmittedTheRowsUpTo40(config));
        SnapshotUnderTest snapshot = new SnapshotUnderTest(config, tableWithoutDeclaredPrimaryKey());
        snapshot.nextChunkHas(41L, 42L);
        snapshot.init(null, offsets);

        // The connector emits a change before the window of that chunk closes, and stops again. The offsets
        // of that record have the row that the snapshot had emitted last. Without a row there, the connector
        // would read the table from its first row after the next start.
        IncrementalSnapshotContext<TableId> stoppedAgain = snapshotOf(afterARestart(config, offsets));

        assertThat(stoppedAgain.chunkEndPosititon()).containsExactly("40");
        assertThat(stoppedAgain.maximumKey().orElse(null)).containsExactly("99");
    }

    @Test
    public void snapshotReadsATableFromItsFirstRowWhenTheStoredRowDoesNotFitTheColumnsThatOrderItsChunks() throws Exception {
        // The offsets are of a connector that ordered the chunks of the table by a custom message key and the
        // primary key. The connector starts without that message key.
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext stopped = new CockroachDBOffsetContext(config);
        snapshotOf(stopped).addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(), "");
        snapshotOf(stopped).maximumKey(new Object[]{ "z", "99" });
        snapshotOf(stopped).sendEvent(new Object[]{ "m", "40" });
        CockroachDBOffsetContext offsets = afterARestart(config, stopped);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(config, tableWithoutDeclaredPrimaryKey());
        snapshot.nextChunkHas(1L, 2L);
        Logger logger = (Logger) LoggerFactory.getLogger(CockroachDBSignalBasedIncrementalSnapshotChangeEventSource.class);
        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        logger.addAppender(log);

        try {
            snapshot.init(null, offsets);
        }
        finally {
            logger.detachAppender(log);
            log.stop();
        }

        assertThat(snapshot.startsOfChunks).containsExactly("start");
        // The read of the chunk asks for the last key of the table again as well.
        assertThat(snapshot.lastKeyWasKnownAtChunks).containsExactly(false);
        assertThat(log.list).anySatisfy(event -> {
            assertThat(event.getLevel()).isEqualTo(Level.WARN);
            assertThat(event.getFormattedMessage()).contains("testdb.public.notes", "from its first row");
        });
    }

    @Test
    public void snapshotOfATableWithoutTheSurrogateKeyOfItsSignalDoesNotStopTheStartOfTheConnector() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext stopped = new CockroachDBOffsetContext(config);
        snapshotOf(stopped).addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(), "dropped_column");
        snapshotOf(stopped).maximumKey(new Object[]{ "z", "99" });
        snapshotOf(stopped).sendEvent(new Object[]{ "m", "40" });
        CockroachDBOffsetContext offsets = afterARestart(config, stopped);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(config, tableWithoutDeclaredPrimaryKey());

        snapshot.init(null, offsets);

        // The read of the chunk reports the table and goes on to the next one.
        assertThat(snapshot.chunksRead).isEqualTo(1);
    }

    @Test
    public void signalOfARunningSnapshotThatArrivesAgainAddsNoTable() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext offsets = afterARestart(config, offsetsOfASnapshotThatHasEmittedTheRowsUpTo40(config));
        SnapshotUnderTest snapshot = new SnapshotUnderTest(config);
        snapshot.nextChunkHas(41L, 42L);
        snapshot.init(null, offsets);

        // CockroachDB delivers the events since the cursor of the offsets again, and the signal is one of them.
        snapshot.addDataCollectionNamesToSnapshot(signal("signal-1", offsets), snapshotOfTables("testdb.public.notes", "testdb.public.accounts"));

        assertThat(snapshotOf(offsets).getDataCollections()).extracting(DataCollection::getId).containsExactly(NOTES, ACCOUNTS);
        assertThat(snapshot.chunksRead).isEqualTo(1);
    }

    @Test
    public void signalThatArrivesAgainAddsTheTableThatTheSnapshotHasReadToItsEnd() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext stopped = offsetsOfASnapshotThatHasEmittedTheRowsUpTo40(config);
        // The snapshot has read the first table of the signal to its end.
        snapshotOf(stopped).nextDataCollection();
        CockroachDBOffsetContext offsets = afterARestart(config, stopped);
        SnapshotUnderTest snapshot = new SnapshotUnderTest(config);

        snapshot.addDataCollectionNamesToSnapshot(signal("signal-1", offsets), snapshotOfTables("testdb.public.notes", "testdb.public.accounts"));

        // The connector cannot tell this signal from a new one with its id, which asks for the table again.
        assertThat(snapshotOf(offsets).getDataCollections()).extracting(DataCollection::getId).containsExactly(ACCOUNTS, NOTES);
    }

    @Test
    public void signalWithAnotherIdAddsItsTablesToARunningSnapshot() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext offsets = afterARestart(config, offsetsOfASnapshotThatHasEmittedTheRowsUpTo40(config));
        SnapshotUnderTest snapshot = new SnapshotUnderTest(config);

        snapshot.addDataCollectionNamesToSnapshot(signal("signal-2", offsets), snapshotOfTables("testdb.public.notes"));

        assertThat(snapshotOf(offsets).getDataCollections()).extracting(DataCollection::getId).containsExactly(NOTES, ACCOUNTS, NOTES);
    }

    @Test
    public void signalWithoutAnIdIsNotTakenForOneThatArrivesAgain() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext offsets = new CockroachDBOffsetContext(config);
        snapshotOf(offsets).addDataCollectionNamesToSnapshot(null, List.of("testdb.public.accounts"), List.of(), "");
        SnapshotUnderTest snapshot = new SnapshotUnderTest(config);

        snapshot.addDataCollectionNamesToSnapshot(signal(null, offsets), snapshotOfTables("testdb.public.notes"));

        assertThat(snapshotOf(offsets).getDataCollections()).extracting(DataCollection::getId).containsExactly(ACCOUNTS, NOTES);
    }

    @Test
    public void signalWithTheIdOfARunningSnapshotAddsTheTablesThatTheSnapshotDoesNotHave() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext offsets = afterARestart(config, offsetsOfASnapshotThatHasEmittedTheRowsUpTo40(config));
        SnapshotUnderTest snapshot = new SnapshotUnderTest(config);

        // Another signal has the id of the signal that started the snapshot, and one of its tables.
        snapshot.addDataCollectionNamesToSnapshot(signal("signal-1", offsets), snapshotOfTables("testdb.public.accounts", "testdb.public.orders"));

        assertThat(snapshotOf(offsets).getDataCollections()).extracting(DataCollection::getId).containsExactly(NOTES, ACCOUNTS, ORDERS);
    }

    @Test
    public void signalWithAPatternAndTheIdOfARunningSnapshotAddsTheTablesThatTheSnapshotDoesNotHave() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext offsets = afterARestart(config, offsetsOfASnapshotThatHasEmittedTheRowsUpTo40(config));
        SnapshotUnderTest snapshot = new SnapshotUnderTest(config, tableWithId(NOTES), tableWithId(ACCOUNTS), tableWithId(ORDERS));

        snapshot.addDataCollectionNamesToSnapshot(signal("signal-1", offsets), snapshotOfTables("testdb\\.public\\..*"));

        assertThat(snapshotOf(offsets).getDataCollections()).extracting(DataCollection::getId).containsExactly(NOTES, ACCOUNTS, ORDERS);
    }

    @Test
    public void signalWithTheIdOfARunningSnapshotAddsATableAgainForAnotherConditionOrSurrogateKey() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext offsets = afterARestart(config, offsetsOfASnapshotThatHasEmittedTheRowsUpTo40(config));
        SnapshotUnderTest snapshot = new SnapshotUnderTest(config);

        snapshot.addDataCollectionNamesToSnapshot(signal("signal-1", offsets), snapshotOfTablesWhere("id > 50", "", "testdb.public.accounts"));
        snapshot.addDataCollectionNamesToSnapshot(signal("signal-1", offsets), snapshotOfTablesWhere("", "region", "testdb.public.accounts"));

        List<DataCollection<TableId>> tables = snapshotOf(offsets).getDataCollections();
        assertThat(tables).extracting(DataCollection::getId).containsExactly(NOTES, ACCOUNTS, ACCOUNTS, ACCOUNTS);
        assertThat(tables.get(2).getAdditionalCondition()).contains("(id > 50)");
        assertThat(tables.get(3).getSurrogateKey()).contains("region");
    }

    @Test
    public void signalWithAConditionAndASurrogateKeyThatArrivesAgainAddsNoTable() throws Exception {
        CockroachDBConnectorConfig config = createConfig(Map.of());
        CockroachDBOffsetContext stopped = new CockroachDBOffsetContext(config);
        IncrementalSnapshotContext<TableId> running = snapshotOf(stopped);
        running.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes"), List.of(filterOf("testdb.public.notes", "id > 50")), "region");
        running.maximumKey(new Object[]{ "99" });
        running.sendEvent(new Object[]{ "40" });
        // The offsets keep the condition in parentheses, and every start of the connector adds a pair of them.
        CockroachDBOffsetContext offsets = afterARestart(config, afterARestart(config, stopped));
        assertThat(snapshotOf(offsets).getDataCollections().get(0).getAdditionalCondition()).contains("(((id > 50)))");
        SnapshotUnderTest snapshot = new SnapshotUnderTest(config);

        snapshot.addDataCollectionNamesToSnapshot(signal("signal-1", offsets), snapshotOfTablesWhere("id > 50", "region", "testdb.public.notes"));

        assertThat(snapshotOf(offsets).getDataCollections()).extracting(DataCollection::getId).containsExactly(NOTES);
    }

    private static final TableId ACCOUNTS = new TableId("testdb", "public", "accounts");
    private static final TableId ORDERS = new TableId("testdb", "public", "orders");

    @SuppressWarnings("unchecked")
    private static IncrementalSnapshotContext<TableId> snapshotOf(CockroachDBOffsetContext offsets) {
        return (IncrementalSnapshotContext<TableId>) offsets.getIncrementalSnapshotContext();
    }

    /** The offsets of a snapshot of two tables that has emitted the rows up to 40 of the first one. */
    private static CockroachDBOffsetContext offsetsOfASnapshotThatHasEmittedTheRowsUpTo40(CockroachDBConnectorConfig config) {
        CockroachDBOffsetContext offsets = new CockroachDBOffsetContext(config);
        IncrementalSnapshotContext<TableId> snapshot = snapshotOf(offsets);
        snapshot.addDataCollectionNamesToSnapshot("signal-1", List.of("testdb.public.notes", "testdb.public.accounts"), List.of(), "");
        snapshot.maximumKey(new Object[]{ "99" });
        snapshot.sendEvent(new Object[]{ "40" });
        return offsets;
    }

    /** The offsets that a connector finds when it starts after one that has stopped with the given offsets. */
    private static CockroachDBOffsetContext afterARestart(CockroachDBConnectorConfig config, CockroachDBOffsetContext stopped) {
        return new CockroachDBOffsetContext.Loader(config).load(stopped.getOffset());
    }

    private static boolean isOfAnIncrementalSnapshot(String offsetKey) {
        return offsetKey.startsWith(AbstractIncrementalSnapshotContext.INCREMENTAL_SNAPSHOT_KEY);
    }

    private static SignalPayload<CockroachDBPartition> signal(String id, OffsetContext offsets) {
        return new SignalPayload<>(null, id, "execute-snapshot", null, offsets, Map.of());
    }

    private static SnapshotConfiguration snapshotOfTables(String... tables) {
        // A signal without a surrogate key has an empty one.
        return SnapshotConfiguration.Builder.builder().dataCollections(List.of(tables)).surrogateKey("").build();
    }

    private static SnapshotConfiguration snapshotOfTablesWhere(String condition, String surrogateKey, String... tables) {
        SnapshotConfiguration.Builder signal = SnapshotConfiguration.Builder.builder().dataCollections(List.of(tables)).surrogateKey(surrogateKey);
        if (!condition.isEmpty()) {
            List.of(tables).forEach(table -> signal.addCondition(filterOf(table, condition)));
        }
        return signal.build();
    }

    private static AdditionalCondition filterOf(String table, String filter) {
        return AdditionalCondition.AdditionalConditionBuilder.builder().dataCollection(Pattern.compile(table)).filter(filter).build();
    }

    private static Table tableWithId(TableId id) {
        return Table.editor()
                .tableId(id)
                .addColumn(Column.editor().name("id").type("INT8").jdbcType(Types.BIGINT).optional(false).create())
                .setPrimaryKeyNames("id")
                .create();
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
        private boolean nextChunkIsOfTheNextTable;
        /** Where each chunk started that was read: the last row of the chunk before it, or "start". */
        private final List<String> startsOfChunks = new ArrayList<>();
        /** For each chunk that was read, whether the snapshot knew the last key of the table. */
        private final List<Boolean> lastKeyWasKnownAtChunks = new ArrayList<>();

        /**
         * @param tables the tables whose definition the connector has
         */
        @SuppressWarnings("unchecked")
        SnapshotUnderTest(CockroachDBConnectorConfig config, Table... tables) {
            super(config, connectionOf(config), mock(EventDispatcher.class), schemaWith(tables), Clock.system(),
                    mock(SnapshotProgressListener.class), mock(DataChangeEventListener.class), mock(NotificationService.class, RETURNS_DEEP_STUBS),
                    List.of(NOTES));
        }

        private static CockroachDBConnection connectionOf(CockroachDBConnectorConfig config) {
            CockroachDBConnection connection = mock(CockroachDBConnection.class);
            doReturn(new CockroachDBChunkQueryBuilder<TableId>(config, connection)).when(connection).chunkQueryBuilder(any());
            return connection;
        }

        private static CockroachDBSchema schemaWith(Table... tables) {
            CockroachDBSchema schema = mock(CockroachDBSchema.class);
            for (Table table : tables) {
                doReturn(table).when(schema).tableFor(table.id());
            }
            doReturn(Arrays.stream(tables).map(Table::id).collect(Collectors.toCollection(LinkedHashSet::new))).when(schema).tableIds();
            return schema;
        }

        static Struct keyOf(long id) {
            return new Struct(KEY).put("id", id);
        }

        void hasRead(long id) {
            window.put(keyOf(id), new Object[]{ id, "text", chunksRead });
        }

        int rowsToEmit() {
            return window.size();
        }

        /** A change of the row has arrived while the window of its chunk was open. */
        void changeHasDropped(long id) {
            window.remove(keyOf(id));
        }

        /** The snapshot of the table ends without a read, and the next table is the one of the snapshot. */
        void goesOnToTheNextTable() {
            window.clear();
            context.nextDataCollection();
        }

        List<Long> keysToEmit() {
            return window.keySet().stream().map(key -> key.getInt64("id")).collect(Collectors.toList());
        }

        /** For each row to emit, the number of the read of a chunk that returned it. */
        List<Object> readsOfRowsToEmit() {
            return window.values().stream().map(row -> row[2]).collect(Collectors.toList());
        }

        /** The rows that the next read of a chunk returns. */
        void nextChunkHas(long... ids) {
            nextChunk = ids;
        }

        /** The next read finds no more rows of the table and returns these rows of the next one. */
        void nextChunkIsOfTheNextTable(long... ids) {
            nextChunkIsOfTheNextTable = true;
            nextChunk = ids;
        }

        @Override
        void readRowsOfChunk(CockroachDBPartition partition, OffsetContext offsetContext) {
            chunksRead++;
            context.startNewChunk();
            if (nextChunkIsOfTheNextTable) {
                context.nextDataCollection();
                nextChunkIsOfTheNextTable = false;
            }
            final Object[] start = context.chunkEndPosititon();
            startsOfChunks.add(start == null ? "start" : String.valueOf(start[0]));
            lastKeyWasKnownAtChunks.add(context.maximumKey().isPresent());
            for (long id : nextChunk) {
                hasRead(id);
                context.nextChunkPosition(new Object[]{ String.valueOf(id) });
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
