/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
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
import io.debezium.pipeline.signal.actions.snapshotting.AdditionalCondition;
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

    /** The table of the chunk whose rows the snapshot holds. */
    private DataCollection<TableId> tableOfHeldChunk;

    /**
     * Whether the connector has started a changefeed that does not start at a cursor of the offsets since the
     * snapshot has read the chunk that it holds (see {@link #changefeedStartedWithoutCursor}).
     */
    private volatile boolean heldChunkIsOlderThanChangefeed;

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

    /**
     * Continues the incremental snapshot that the offsets have (see {@link CockroachDBOffsetContext#getOffset()}):
     * with the chunk after the last row that the snapshot had emitted when the connector stopped, and then
     * with the tables that it had not started.
     */
    @Override
    @SuppressWarnings("unchecked")
    public void init(CockroachDBPartition partition, OffsetContext offsetContext) {
        if (offsetContext != null) {
            continueFrom((IncrementalSnapshotContext<TableId>) offsetContext.getIncrementalSnapshotContext());
        }
        super.init(partition, offsetContext);
    }

    /**
     * Prepares the snapshot that the offsets had for its first chunk since the connector started.
     * <p>The offsets of the records that the connector emits from now on keep the last row that the snapshot
     * had emitted, until it emits the next one. The snapshot has that row as the start of its next chunk
     * only, and the offsets would have no row: a connector that stops again before the window of that chunk
     * closes would read the table from its first row.
     * <p>A stored row that has another number of values than the table has columns that order its chunks
     * cannot bound a chunk: the record key or the primary key of the table is not the one that it had when
     * the connector stopped. The snapshot reads such a table from its first row.
     */
    private void continueFrom(IncrementalSnapshotContext<TableId> stored) {
        if (stored == null || !stored.snapshotRunning()) {
            return;
        }
        final TableId tableId = stored.currentDataCollectionId().getId();
        final Object[] lastRow = stored.chunkEndPosititon();
        final Object[] lastKey = stored.maximumKey().orElse(null);
        final int columns = numberOfColumnsThatOrderTheChunks(tableId, stored);
        if (columns > 0 && (lastRow != null && lastRow.length != columns || lastKey != null && lastKey.length != columns)) {
            LOGGER.warn("The offsets have an incremental snapshot of table {} with a row that does not fit the {} column(s) that "
                    + "order the chunks of the table. The record key or the primary key of the table has changed since the "
                    + "connector stopped. The snapshot reads the table from its first row.", tableId, columns);
            stored.nextChunkPosition(null);
            stored.maximumKey(null);
            return;
        }
        if (lastRow != null) {
            stored.sendEvent(lastRow);
        }
        LOGGER.info("The offsets have an incremental snapshot of {} table(s). It continues with table {}, {}.",
                stored.getDataCollections().size(), tableId, lastRow != null ? "after the last row that it had emitted" : "from its first row");
    }

    /**
     * The number of columns that order the chunks of a table, or 0 for a table that the read of a chunk
     * reports: one that the connector does not know, or one without the surrogate key of its signal.
     */
    private int numberOfColumnsThatOrderTheChunks(TableId tableId, IncrementalSnapshotContext<TableId> snapshot) {
        final Table table = cockroachDBSchema.tableFor(tableId);
        if (table == null) {
            return 0;
        }
        try {
            return chunkQueryBuilder.getQueryColumns(snapshot, table).size();
        }
        catch (IllegalArgumentException e) {
            return 0;
        }
    }

    /**
     * Adds the tables of a snapshot signal, except for the tables that the snapshot still has to read for a
     * signal with the same id, with the same condition and the same surrogate key.
     * <p>CockroachDB delivers the events since the cursor of the offsets again after a restart, and the signal
     * that started the snapshot is one of them until a resolved timestamp has passed it. The connector
     * continues the snapshot from the offsets, so these tables would be read a second time. A signal with the
     * id of an earlier one that asks for other tables, or for a table with another condition or surrogate key,
     * adds them as every signal does. That holds for a table that the snapshot has read to its end as well:
     * the connector cannot tell the signal that arrives again from a new one with its id.
     */
    @Override
    @SuppressWarnings("unchecked")
    public void addDataCollectionNamesToSnapshot(
                                                 SignalPayload<CockroachDBPartition> signalPayload,
                                                 SnapshotConfiguration snapshotConfiguration)
            throws InterruptedException {
        final Optional<SnapshotConfiguration> toAdd = withoutTablesThatTheSnapshotHas(
                (IncrementalSnapshotContext<TableId>) signalPayload.offsetContext.getIncrementalSnapshotContext(), signalPayload.id, snapshotConfiguration);
        if (toAdd.isEmpty()) {
            LOGGER.info("The incremental snapshot that the signal '{}' started is still running. CockroachDB has delivered the "
                    + "signal again, and the connector ignores it.", signalPayload.id);
            return;
        }
        List<String> uncaptured = findUncapturedDataCollections(
                capturedTables, snapshotConfiguration.getDataCollections());
        if (!uncaptured.isEmpty()) {
            LOGGER.warn("Incremental snapshot signal '{}' requests data collection pattern(s) {} that match no table "
                    + "in the running CockroachDB changefeed capture set. table.include.list patterns are resolved "
                    + "only when the connector starts; a table created later is not streamed even if it matches the "
                    + "configured pattern. Restart the connector to rediscover the table and then reissue the "
                    + "snapshot signal; without that restart, subsequent changes will not be captured.", signalPayload.id, uncaptured);
        }
        super.addDataCollectionNamesToSnapshot(signalPayload, toAdd.get());
    }

    /**
     * The signal without the tables that the snapshot still has to read for a signal with the same id, with
     * the same condition and the same surrogate key. It is the signal as it has arrived when the snapshot has
     * none of its tables, and empty when the snapshot has all of them.
     */
    private Optional<SnapshotConfiguration> withoutTablesThatTheSnapshotHas(IncrementalSnapshotContext<TableId> snapshot, String signalId,
                                                                            SnapshotConfiguration signal) {
        if (signalId == null || snapshot == null) {
            return Optional.of(signal);
        }
        final Set<String> queued = snapshot.getDataCollections().stream()
                .filter(table -> signalId.equals(table.getCorrelationId().orElse(null)) && isRequestOf(signal, table))
                .map(table -> table.getId().identifier())
                .collect(Collectors.toSet());
        if (queued.isEmpty()) {
            return Optional.of(signal);
        }
        final List<String> toAdd = new ArrayList<>();
        final List<String> left = new ArrayList<>();
        for (String requested : signal.getDataCollections()) {
            final Pattern pattern;
            try {
                pattern = Pattern.compile(requested);
            }
            catch (PatternSyntaxException e) {
                // The base class reports the pattern.
                return Optional.of(signal);
            }
            final List<String> tables = cockroachDBSchema.tableIds().stream()
                    .map(TableId::identifier)
                    .filter(table -> pattern.matcher(table).matches())
                    .collect(Collectors.toList());
            if (tables.isEmpty()) {
                // The base class takes a pattern that matches no table for the name of one.
                if (queued.stream().anyMatch(table -> pattern.matcher(table).matches())) {
                    left.add(requested);
                }
                else {
                    toAdd.add(requested);
                }
            }
            for (String table : tables) {
                if (queued.contains(table)) {
                    left.add(table);
                }
                else {
                    toAdd.add(Pattern.quote(table));
                }
            }
        }
        if (left.isEmpty()) {
            return Optional.of(signal);
        }
        if (toAdd.isEmpty()) {
            return Optional.empty();
        }
        LOGGER.info("The incremental snapshot still has to read {} for a signal with the id '{}'. Of the signal that has arrived "
                + "with this id, the connector adds the other tables only.", left, signalId);
        final SnapshotConfiguration.Builder rest = SnapshotConfiguration.Builder.builder().dataCollections(toAdd).surrogateKey(signal.getSurrogateKey());
        signal.getAdditionalConditions().forEach(rest::addCondition);
        return Optional.of(rest.build());
    }

    /**
     * Whether the signal asks for a table of the snapshot as the snapshot has it: with the same condition and
     * the same surrogate key. The offsets keep a condition in the parentheses in which the snapshot uses it,
     * and every start of the connector adds a pair of them.
     */
    private static boolean isRequestOf(SnapshotConfiguration signal, DataCollection<TableId> queued) {
        final String table = queued.getId().identifier();
        String condition = "";
        for (AdditionalCondition candidate : signal.getAdditionalConditions()) {
            if (candidate.getDataCollection().matcher(table).matches()) {
                condition = candidate.getFilter() == null ? "" : candidate.getFilter();
                break;
            }
        }
        final String surrogateKey = signal.getSurrogateKey() == null ? "" : signal.getSurrogateKey();
        return surrogateKey.equals(queued.getSurrogateKey().orElse("")) && isInParentheses(queued.getAdditionalCondition().orElse(""), condition);
    }

    /** Whether the text is the condition in one or more pairs of parentheses, or both are empty. */
    private static boolean isInParentheses(String text, String condition) {
        if (condition.isEmpty()) {
            return text.isEmpty();
        }
        final int pairs = (text.length() - condition.length()) / 2;
        return pairs > 0 && text.equals("(".repeat(pairs) + condition + ")".repeat(pairs));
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
     * when the definition of the table changes (see {@link #processSchemaChange}), and when the window of the
     * chunk has not closed by the next read (see {@link #goBackToAChunkWhoseWindowHasNotClosed}).
     */
    @Override
    protected void readChunk(CockroachDBPartition partition, OffsetContext offsetContext) throws InterruptedException {
        if (context != null && context.snapshotRunning() && !context.isSnapshotPaused()) {
            goBackToAChunkWhoseWindowHasNotClosed();
        }
        final DataCollection<TableId> table = context != null ? context.currentDataCollectionId() : null;
        final Object[] end = context != null ? context.chunkEndPosititon() : null;
        readRowsOfChunk(partition, offsetContext);
        if (context != null && !window.isEmpty()) {
            // A read that finds no more rows of a table goes on to the first chunk of the next table.
            startOfHeldChunk = context.currentDataCollectionId() == table ? end : null;
            tableOfHeldChunk = context.currentDataCollectionId();
            context.openWindow(context.currentChunkId());
        }
    }

    /** Reads a chunk as the incremental snapshot of every connector does. */
    void readRowsOfChunk(CockroachDBPartition partition, OffsetContext offsetContext) throws InterruptedException {
        super.readChunk(partition, offsetContext);
    }

    /**
     * Goes back to the start of the chunk that the snapshot holds, before a read that would go on with the
     * chunk after it, when the window of that chunk has not closed. The snapshot drops the rows of the chunk,
     * and the read that follows reads the chunk again.
     * <p>The snapshot reads the next chunk when the window of a chunk closes, so it holds no rows at a read.
     * There are two exceptions:
     * <ul>
     * <li>The connector has started a changefeed that does not deliver the signals of the chunk (see
     * {@link #changefeedStartedWithoutCursor}). Changes can have dropped every row of the chunk by then.</li>
     * <li>A snapshot that was paused resumes before the signal has arrived that closes the window of its
     * chunk. A read of the next chunk would add its rows to the rows that the snapshot holds, and
     * {@link #startOfHeldChunk} would be the start of the second chunk only: a read from there, after a
     * change of the definition of the table or after a changefeed without a cursor, would leave out the
     * first chunk. The signals of the chunk that the snapshot drops are ignored when they arrive.</li>
     * </ul>
     */
    private void goBackToAChunkWhoseWindowHasNotClosed() {
        // The signals of the read that follows are changes for every changefeed that the connector has started.
        final boolean olderThanChangefeed = heldChunkIsOlderThanChangefeed;
        heldChunkIsOlderThanChangefeed = false;
        if (!olderThanChangefeed && window.isEmpty()) {
            return;
        }
        final TableId tableId = context.currentDataCollectionId().getId();
        if (olderThanChangefeed) {
            LOGGER.info("The connector has started a changefeed that does not start at a cursor of the offsets, and the incremental "
                    + "snapshot of table {} had read a chunk before. That changefeed does not deliver the signals of the chunk, so "
                    + "the snapshot reads the chunk again.", tableId);
        }
        else {
            LOGGER.info("The incremental snapshot of table {} holds {} row(s) of a chunk whose window has not closed. The "
                    + "snapshot reads that chunk again.", tableId, window.size());
        }
        final Object[] start = startOfHeldChunk;
        final boolean holdsChunkOfTheTable = tableOfHeldChunk == context.currentDataCollectionId();
        window.clear();
        // This closes the window and goes back to the last row that the snapshot has emitted. The start of
        // the chunk that the snapshot held is a row of the table of that chunk, so the read starts there only
        // when the snapshot still reads that table.
        context.revertChunk();
        if (holdsChunkOfTheTable) {
            context.nextChunkPosition(start);
        }
    }

    /**
     * Emits the rows of the chunk whose window has closed. A changefeed has delivered the signal that closes
     * the window, so the snapshot goes on with the next chunk also when the connector has started a changefeed
     * without a cursor of the offsets since it has read the chunk (see {@link #changefeedStartedWithoutCursor}):
     * that was another changefeed than the one of the signal table, or the signals were written after its
     * start.
     */
    @Override
    protected void sendWindowEvents(CockroachDBPartition partition, OffsetContext offsetContext) throws InterruptedException {
        heldChunkIsOlderThanChangefeed = false;
        super.sendWindowEvents(partition, offsetContext);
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
        // This closes the window. It also goes back to the last row that the snapshot has emitted, which is
        // before the start of the chunk when a change has dropped the last rows of the chunk before it.
        context.revertChunk();
        context.nextChunkPosition(start);
        readChunk(partition, offsetContext);
    }

    /**
     * The connector has started a changefeed that does not start at a cursor of the offsets: it starts with an
     * initial scan as of the current time, or at the current time. The signals of the chunk that the snapshot
     * holds were written before that, so for this changefeed they are rows of the scan or no events at all,
     * and the window of the chunk would never close: the snapshot would read no row after it. A connector that
     * starts with the offsets of a record from before the first resolved timestamp of its changefeed is in
     * this place, because the snapshot reads its next chunk before the connector starts to stream. So is one
     * whose changefeed has failed at its cursor and gets a new one with an initial scan.
     * <p>The snapshot reads that chunk again at the next resolved timestamp (see
     * {@link #resolvedTimestampArrived}), unless the signal that closes its window arrives before: the
     * connector can have more than one changefeed, and the one that has started is not always the one of the
     * signal table.
     */
    void changefeedStartedWithoutCursor() {
        heldChunkIsOlderThanChangefeed = context != null && context.snapshotRunning();
    }

    /**
     * Reads the chunk again that the snapshot had read before the connector started a changefeed without a
     * cursor of the offsets (see {@link #changefeedStartedWithoutCursor}), from where that chunk started. The
     * signals of this read are changes for that changefeed. The snapshot drops the rows that it held, and it
     * emits the rows of a chunk when the window of the chunk closes, so no row is emitted twice.
     * <p>The connector calls this at every resolved timestamp. The first one of a sinkless changefeed with an
     * initial scan follows the scan: before it, the rows of the scan would drop the rows of the chunk again.
     * With a Kafka sink, a resolved timestamp of another topic can arrive before the rows of the scan of the
     * table, which then take the place of the rows of the chunk. A snapshot that is paused reads its chunk
     * again when it resumes (see {@link #goBackToAChunkWhoseWindowHasNotClosed}).
     */
    @SuppressWarnings("unchecked")
    void resolvedTimestampArrived(CockroachDBPartition partition, OffsetContext offsetContext) throws InterruptedException {
        if (!heldChunkIsOlderThanChangefeed) {
            return;
        }
        context = (IncrementalSnapshotContext<TableId>) offsetContext.getIncrementalSnapshotContext();
        if (context == null || !context.snapshotRunning()) {
            heldChunkIsOlderThanChangefeed = false;
            return;
        }
        if (!context.isSnapshotPaused()) {
            readChunk(partition, offsetContext);
        }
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
