/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import java.sql.SQLException;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.connector.cockroachdb.connection.CockroachDBConnection;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.notification.NotificationService;
import io.debezium.pipeline.signal.SignalPayload;
import io.debezium.pipeline.signal.actions.snapshotting.SnapshotConfiguration;
import io.debezium.pipeline.source.snapshot.incremental.DataCollection;
import io.debezium.pipeline.source.snapshot.incremental.IncrementalSnapshotContext;
import io.debezium.pipeline.source.snapshot.incremental.SignalBasedIncrementalSnapshotChangeEventSource;
import io.debezium.pipeline.source.spi.DataChangeEventListener;
import io.debezium.pipeline.source.spi.SnapshotProgressListener;
import io.debezium.pipeline.spi.ChangeRecordEmitter;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.schema.DatabaseSchema;
import io.debezium.spi.schema.DataCollectionId;
import io.debezium.util.Clock;

/**
 * CockroachDB implementation of {@link SignalBasedIncrementalSnapshotChangeEventSource}.
 * Refreshes the table schema from {@code information_schema} before each incremental
 * snapshot to ensure the schema is current (leveraging the schema evolution support
 * added in debezium/dbz#1629).
 *
 * @author Virag Tripathi
 */
public class CockroachDBSignalBasedIncrementalSnapshotChangeEventSource
        extends SignalBasedIncrementalSnapshotChangeEventSource<CockroachDBPartition, TableId> {

    private static final Logger LOGGER = LoggerFactory.getLogger(CockroachDBSignalBasedIncrementalSnapshotChangeEventSource.class);

    private final CockroachDBConnection cockroachDBConnection;
    private final CockroachDBSchema cockroachDBSchema;
    private final Set<TableId> capturedTables;

    /**
     * Where the chunk starts whose rows the snapshot holds: the last row of the chunk before it, or
     * {@code null} for the first chunk of a table.
     */
    private Object[] startOfHeldChunk;

    public CockroachDBSignalBasedIncrementalSnapshotChangeEventSource(
                                                                      RelationalDatabaseConnectorConfig config,
                                                                      JdbcConnection jdbcConnection,
                                                                      EventDispatcher<CockroachDBPartition, TableId> dispatcher,
                                                                      DatabaseSchema<?> databaseSchema,
                                                                      Clock clock,
                                                                      SnapshotProgressListener<CockroachDBPartition> progressListener,
                                                                      DataChangeEventListener<CockroachDBPartition> dataChangeEventListener,
                                                                      NotificationService<CockroachDBPartition, ? extends OffsetContext> notificationService,
                                                                      Collection<TableId> capturedTables) {
        super(config, jdbcConnection, dispatcher, databaseSchema, clock, progressListener, dataChangeEventListener, notificationService);
        if (!(jdbcConnection instanceof CockroachDBConnection)) {
            throw new IllegalArgumentException("Expected CockroachDBConnection but got " + jdbcConnection.getClass().getName());
        }
        if (!(databaseSchema instanceof CockroachDBSchema)) {
            throw new IllegalArgumentException("Expected CockroachDBSchema but got " + databaseSchema.getClass().getName());
        }
        this.cockroachDBConnection = (CockroachDBConnection) jdbcConnection;
        this.cockroachDBSchema = (CockroachDBSchema) databaseSchema;
        this.capturedTables = Set.copyOf(capturedTables);
    }

    @Override
    public void addDataCollectionNamesToSnapshot(
                                                 SignalPayload<CockroachDBPartition> signalPayload,
                                                 SnapshotConfiguration snapshotConfiguration)
            throws InterruptedException {
        List<String> uncaptured = findUncapturedDataCollections(
                capturedTables, snapshotConfiguration.getDataCollections());
        if (!uncaptured.isEmpty()) {
            LOGGER.warn("Incremental snapshot signal '{}' requests data collection pattern(s) {} that match no table "
                    + "in the running CockroachDB changefeed capture set. table.include.list patterns are resolved "
                    + "only when the connector starts; a table created later is not streamed even if it matches the "
                    + "configured pattern. Restart the connector to rediscover the table and then reissue the "
                    + "snapshot signal; without that restart, subsequent changes will not be captured.", signalPayload.id, uncaptured);
        }
        super.addDataCollectionNamesToSnapshot(signalPayload, snapshotConfiguration);
    }

    static List<String> findUncapturedDataCollections(Collection<TableId> capturedTables, List<String> requestedPatterns) {
        return requestedPatterns.stream()
                .filter(requested -> {
                    try {
                        Pattern pattern = Pattern.compile(requested);
                        return capturedTables.stream().noneMatch(table -> matches(pattern, table));
                    }
                    catch (PatternSyntaxException e) {
                        LOGGER.warn("Incremental snapshot signal contains malformed data collection pattern '{}'; "
                                + "treating it as uncaptured: {}", requested, e.getDescription());
                        return true;
                    }
                })
                .collect(Collectors.toList());
    }

    private static boolean matches(Pattern pattern, TableId table) {
        if (pattern.matcher(table.identifier()).matches()) {
            return true;
        }
        String schemaAndTable = table.schema() == null || table.schema().isEmpty()
                ? table.table()
                : table.schema() + "." + table.table();
        return pattern.matcher(schemaAndTable).matches();
    }

    /**
     * Incremental snapshot reads are issued by the connector, not delivered by the changefeed, so
     * they have no commit timestamp to report. Clear the value left behind by the last changefeed
     * event before the record is built; otherwise every snapshot record repeats it as its own
     * (debezium/dbz#2944).
     */
    @Override
    protected ChangeRecordEmitter<CockroachDBPartition> getChangeRecordEmitter(CockroachDBPartition partition, TableId dataCollectionId,
                                                                               OffsetContext offsetContext, Object[] row) {
        ((CockroachDBOffsetContext) offsetContext).setHlc(null);
        return super.getChangeRecordEmitter(partition, dataCollectionId, offsetContext, row);
    }

    /**
     * Reads a chunk, and opens the window of the chunk when the snapshot holds rows of it.
     * <p>The snapshot holds the rows of a chunk until the window of the chunk closes. A change of such a row
     * that arrives while the window is open drops the row: the change has the values of the row, and the row
     * that the snapshot holds would put the values from before the change back when the chunk query has not
     * seen the change.
     * <p>The window of a chunk opens for every connector when the signal arrives that the snapshot wrote before
     * it read the chunk. That tells a change that the chunk query has seen from a later one where every event
     * arrives in the order of the changes. CockroachDB keeps that order among the events of one row only, and
     * the signals are rows of another table. A change that the chunk query has not seen can arrive before the
     * signal that opens the window, and the signal that closes a window can arrive before the one that opens
     * it, which happens after a schema change of a table of the changefeed. The row from before the change is
     * then emitted after the change, and a consumer that applies the records in their order ends with the
     * values from before the change, or with a row that was deleted.
     * <p>So the window is open from the read of the chunk. A change that the chunk query has seen drops its
     * row then as well, which loses nothing: the change has the values of the row, and every later change
     * follows it.
     * <p>The read also keeps where the chunk started, which is from where the snapshot reads the chunk again
     * when the definition of the table changes (see {@link #processSchemaChange}).
     */
    @Override
    protected void readChunk(CockroachDBPartition partition, OffsetContext offsetContext) throws InterruptedException {
        final DataCollection<TableId> table = context != null ? context.currentDataCollectionId() : null;
        final Object[] end = context != null ? context.chunkEndPosititon() : null;
        readRowsOfChunk(partition, offsetContext);
        if (context != null && !window.isEmpty()) {
            // A read that finds no more rows of a table goes on to the first chunk of the next table.
            startOfHeldChunk = context.currentDataCollectionId() == table ? end : null;
            context.openWindow(context.currentChunkId());
        }
    }

    /** Reads a chunk as the incremental snapshot of every connector does. */
    void readRowsOfChunk(CockroachDBPartition partition, OffsetContext offsetContext) throws InterruptedException {
        super.readChunk(partition, offsetContext);
    }

    /**
     * The connector has read another definition of a table (see
     * {@link CockroachDBStreamingChangeEventSource}). The rows that the snapshot of that table has read and not
     * emitted yet have their values in the places of the columns that the table had before, so the snapshot
     * drops them and reads the chunk again, from where that chunk started, with the definition that the table
     * has now. The signals of the chunk that it drops are for a window that no longer exists and are ignored
     * when they arrive.
     * <p>The rows are dropped also when the window of the chunk is not open yet: the connector learns of a
     * column change from an event of the table, which can be one from before the signal that opens the window,
     * and the rows are in the places of the old columns in either case.
     */
    @Override
    @SuppressWarnings("unchecked")
    public void processSchemaChange(CockroachDBPartition partition, OffsetContext offsetContext, DataCollectionId dataCollectionId)
            throws InterruptedException {
        context = (IncrementalSnapshotContext<TableId>) offsetContext.getIncrementalSnapshotContext();
        if (dataCollectionId == null || context == null || !context.snapshotRunning() || context.currentDataCollectionId() == null
                || !dataCollectionId.equals(context.currentDataCollectionId().getId()) || window.isEmpty()) {
            return;
        }
        LOGGER.info("The definition of table {} has changed while its incremental snapshot runs. The snapshot reads the chunk "
                + "again whose {} row(s) it has not emitted yet.", dataCollectionId, window.size());
        final Object[] start = startOfHeldChunk;
        window.clear();
        // This closes the window. It also goes back to the last row that the snapshot has emitted since the
        // connector started, which is no row after a restart, and that would read the table from its first row.
        context.revertChunk();
        context.nextChunkPosition(start);
        readChunk(partition, offsetContext);
    }

    @Override
    protected Table refreshTableSchema(Table table) throws SQLException {
        LOGGER.debug("Refreshing table '{}' schema for incremental snapshot.", table.id());
        cockroachDBConnection.withRetries(() -> cockroachDBSchema.refreshTable(cockroachDBConnection, table.id()));
        return cockroachDBSchema.tableFor(table.id());
    }

    /**
     * Reads a table that the connector has not registered in the form in which it captures every table, which
     * leaves out the virtual computed columns that no event carries. See {@link CockroachDBSchema}.
     */
    @Override
    protected Table readSchemaForTable(TableId tableId) throws SQLException {
        final Table table = cockroachDBConnection.withRetries(() -> cockroachDBSchema.readTable(cockroachDBConnection, tableId));
        if (table == null) {
            throw new DebeziumException("Failed to populate table with schema for " + tableId);
        }
        return table;
    }
}
