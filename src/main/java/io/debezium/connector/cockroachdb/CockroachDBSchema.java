/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.cockroachdb.connection.CockroachDBConnection;
import io.debezium.connector.common.CdcSourceTaskContext;
import io.debezium.relational.Column;
import io.debezium.relational.CustomConverterRegistry;
import io.debezium.relational.RelationalDatabaseSchema;
import io.debezium.relational.Table;
import io.debezium.relational.TableEditor;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchemaBuilder;
import io.debezium.relational.Tables;
import io.debezium.spi.topic.TopicNamingStrategy;

/**
 * Schema manager for the CockroachDB connector.
 *
 * <p>Discovers tables via {@link io.debezium.jdbc.JdbcConnection#readSchema} and registers them
 * with the parent so the {@link io.debezium.pipeline.EventDispatcher} can resolve table schemas
 * at dispatch time. Honors {@code schema.include.list} / {@code schema.exclude.list} and
 * {@code table.include.list} / {@code table.exclude.list} via the inherited {@code TableFilter}.</p>
 *
 * <p>A table is registered without the virtual computed columns that no event carries. CockroachDB does not
 * store a virtual computed column, and a changefeed leaves it out of the row images, or sets it to
 * {@code null} with the changefeed option {@code virtual_columns = 'null'}. A virtual column of the primary
 * index stays, because the changefeed message key carries its value: a virtual column of the declared primary
 * key, and the region column of a {@code REGIONAL BY ROW} table when the region is computed. The shard column
 * of a hash-sharded primary key is the exception: CockroachDB adds it to the primary index and computes it
 * from the columns of the declared primary key, so the table is registered without it and its record key has
 * the other columns of the primary index.</p>
 *
 * @author Virag Tripathi
 */
public class CockroachDBSchema extends RelationalDatabaseSchema {

    private static final Logger LOGGER = LoggerFactory.getLogger(CockroachDBSchema.class);

    /**
     * The virtual computed columns of the tables that have any, whether or not the registered table has the
     * column.
     */
    private final Map<TableId, Set<String>> virtualColumns = new ConcurrentHashMap<>();

    /**
     * The columns of the primary index, in its order, of the tables whose record key leaves one of them out.
     */
    private final Map<TableId, List<String>> primaryIndexColumns = new ConcurrentHashMap<>();

    /** When the definition of each table was read (see {@link #definitionReadOf}). */
    private final Map<TableId, DefinitionRead> definitionReads = new ConcurrentHashMap<>();

    /**
     * One table definition is read and registered at a time, so that of two reads the later one registers its
     * definition last.
     */
    private final Object definitionLock = new Object();

    public CockroachDBSchema(CdcSourceTaskContext<CockroachDBConnectorConfig> cdcSourceTaskContext,
                             TopicNamingStrategy<TableId> topicNamingStrategy,
                             CockroachDBValueConverterProvider valueConverterProvider) {
        super(
                cdcSourceTaskContext.getConfig(),
                topicNamingStrategy,
                cdcSourceTaskContext.getConfig().getTableFilters().dataCollectionFilter(),
                cdcSourceTaskContext.getConfig().getColumnFilter(),
                new TableSchemaBuilder(
                        valueConverterProvider,
                        new CockroachDBDefaultValueConverter(valueConverterProvider),
                        cdcSourceTaskContext.getConfig().schemaNameAdjuster(),
                        new CustomConverterRegistry(Collections.emptyList()),
                        cdcSourceTaskContext.getConfig().getSourceInfoStructMaker().schema(),
                        cdcSourceTaskContext.getConfig().getFieldNamer(),
                        false,
                        cdcSourceTaskContext.getConfig().getEventConvertingFailureHandlingMode()),
                false,
                cdcSourceTaskContext.getConfig().getKeyMapper(),
                cdcSourceTaskContext);
    }

    /**
     * When the connector read the definition of a table.
     *
     * @param clusterTime the timestamp of the cluster before the read, so that the definition is no older than
     *            it, or {@code null} when that is not known
     * @param nanoTime the time after the read, as {@link System#nanoTime()} gives it
     */
    public record DefinitionRead(BigDecimal clusterTime, long nanoTime) {
    }

    /**
     * When the connector read the definition that {@link #tableFor} returns. A caller that needs both asks for
     * the time first: the definition can be read again in between, and it is then newer than the time says,
     * never older.
     *
     * @return the read, or {@code null} for a table whose definition was not read by {@link #initialize} or
     *         {@link #refreshTable}
     */
    public DefinitionRead definitionReadOf(TableId tableId) {
        return definitionReads.get(tableId);
    }

    public void initialize(CockroachDBConnectorConfig config) {
        LOGGER.info("Initializing CockroachDBSchema");
        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            connection.connect();
            initialize(connection);
            LOGGER.info("Schema initialization completed with {} tables", tableIds().size());
        }
        catch (SQLException e) {
            LOGGER.error("Failed to initialize schema", e);
            throw new RuntimeException("Failed to initialize schema", e);
        }
    }

    void initialize(CockroachDBConnection connection) throws SQLException {
        synchronized (definitionLock) {
            final Connection session = connection.connection();
            final BigDecimal clusterTime = clusterTimeOf(session);
            connection.readSchema(tables(), null, null, getTableFilter(), null, true);
            final ComputedColumns computedColumns = ofAllTables(connection);
            for (TableId tableId : List.copyOf(tables().tableIds())) {
                final Table table = tables().forTable(tableId);
                final Table captured = withoutColumnsThatNoEventCarries(computedColumns, table);
                if (captured != table) {
                    tables().overwriteTable(captured);
                }
            }
            refreshSchemas();
            final DefinitionRead read = new DefinitionRead(isStillOpen(connection, session) ? clusterTime : null, System.nanoTime());
            tableIds().forEach(tableId -> definitionReads.put(tableId, read));
        }
    }

    public Table refreshTable(CockroachDBConnection connection, TableId tableId) throws SQLException {
        synchronized (definitionLock) {
            LOGGER.info("Refreshing schema for table {}", tableId);
            final Connection session = connection.connection();
            final BigDecimal clusterTime = clusterTimeOf(session);
            Table updatedTable = readTable(connection, tableId);
            if (updatedTable == null) {
                LOGGER.warn("Table {} no longer exists after schema refresh", tableId);
                return null;
            }
            tables().overwriteTable(updatedTable);
            refreshSchema(tableId);
            // After the definition, so that whoever sees the time of this read gets its definition, or a later one.
            definitionReads.put(tableId, new DefinitionRead(isStillOpen(connection, session) ? clusterTime : null, System.nanoTime()));
            LOGGER.info("Schema refreshed for table {} ({} columns)", tableId, updatedTable.columns().size());
            return updatedTable;
        }
    }

    /**
     * Registers a definition that was not read by {@link #refreshTable}: the incremental snapshot does that for
     * a table that the connector has not registered. When such a definition was read is not known.
     */
    @Override
    public void refresh(Table table) {
        synchronized (definitionLock) {
            definitionReads.remove(table.id());
            super.refresh(table);
        }
    }

    /**
     * Reads the timestamp of the cluster before a table definition is read over the same session. The statements
     * of one session run on one node, whose clock does not go back, so the definition is no older than the
     * timestamp.
     *
     * @return the timestamp, or {@code null} when CockroachDB does not return one. The definition is read all the
     *         same, and the connector then knows nothing about its age.
     * @throws SQLException when the session is closed, as the read of the definition would fail
     */
    private static BigDecimal clusterTimeOf(Connection session) throws SQLException {
        try {
            return new BigDecimal(CockroachDBConnection.clusterTimestamp(session).trim());
        }
        catch (SQLException e) {
            if (session.isClosed()) {
                throw e;
            }
            LOGGER.debug("Could not read the cluster timestamp before a table definition: {}", e.getMessage());
            return null;
        }
        catch (NumberFormatException e) {
            LOGGER.debug("CockroachDB returned a cluster timestamp that is no number: {}", e.getMessage());
            return null;
        }
    }

    /**
     * Whether the definition was read over the session whose timestamp was read before it. The driver closes a
     * session after an I/O error, and the next statement opens another one, possibly to a node whose clock is
     * behind.
     */
    private static boolean isStillOpen(CockroachDBConnection connection, Connection session) throws SQLException {
        return connection.isConnected() && connection.connection() == session;
    }

    /**
     * Reads a table in the form in which the connector captures it, without registering it.
     *
     * @return the table, or {@code null} when it does not exist
     */
    public Table readTable(CockroachDBConnection connection, TableId tableId) throws SQLException {
        Tables temp = new Tables();
        connection.readSchema(temp, null, null, tableId::equals, null, true);
        if (temp.size() == 0) {
            return null;
        }
        return withoutColumnsThatNoEventCarries(ofOneTable(connection), temp.forTable(tableId));
    }

    /**
     * The virtual computed columns of a table, whether or not the registered table has them. An event leaves
     * such a column out or carries it as {@code null}, so neither its absence nor its presence says that the
     * table has changed.
     */
    public Set<String> virtualColumnsOf(TableId tableId) {
        return virtualColumns.getOrDefault(tableId, Set.of());
    }

    /**
     * The names of the columns of a changefeed message key, in the order of the primary index. That is the
     * record key of the table, and for a hash-sharded primary key the shard column in addition.
     */
    public List<String> messageKeyColumnsOf(TableId tableId) {
        final List<String> columns = primaryIndexColumns.get(tableId);
        if (columns != null) {
            return columns;
        }
        final Table table = tableFor(tableId);
        return table == null ? List.of() : table.primaryKeyColumnNames();
    }

    private Table withoutColumnsThatNoEventCarries(ComputedColumns computedColumns, Table table) throws SQLException {
        // Only a table with a computed column can have a virtual one, and most tables have none.
        final Set<String> virtual = table.columns().stream().anyMatch(Column::isGenerated)
                ? computedColumns.virtualColumnsOf(table.id())
                : Set.of();
        if (virtual.isEmpty()) {
            virtualColumns.remove(table.id());
            primaryIndexColumns.remove(table.id());
            return table;
        }
        final Set<String> shardColumns = table.primaryKeyColumnNames().stream().anyMatch(virtual::contains)
                ? computedColumns.shardColumnOfPrimaryKey(table.id())
                : Set.of();
        virtualColumns.put(table.id(), Set.copyOf(virtual));
        final Table captured = withoutColumnsThatNoEventCarries(table, virtual, shardColumns);
        if (captured.primaryKeyColumnNames().equals(table.primaryKeyColumnNames())) {
            primaryIndexColumns.remove(table.id());
        }
        else {
            primaryIndexColumns.put(table.id(), List.copyOf(table.primaryKeyColumnNames()));
        }
        LOGGER.info("Table {} has the virtual computed column(s) {}. A changefeed does not emit their values, so the "
                + "table is captured with the columns {} and the record key {}", table.id(), virtual,
                captured.retrieveColumnNames(), captured.primaryKeyColumnNames());
        return captured;
    }

    /**
     * The catalog reads for the computed columns of tables. The catalog of CockroachDB has no index on the names
     * of tables: a read for one table takes as long as a read for all tables of the database, a time that grows
     * with their number. The read of all table definitions therefore reads the catalog once for all tables.
     */
    private interface ComputedColumns {

        Set<String> virtualColumnsOf(TableId tableId) throws SQLException;

        Set<String> shardColumnOfPrimaryKey(TableId tableId) throws SQLException;
    }

    private static ComputedColumns ofOneTable(CockroachDBConnection connection) {
        return new ComputedColumns() {

            @Override
            public Set<String> virtualColumnsOf(TableId tableId) throws SQLException {
                return connection.readVirtualColumns(tableId);
            }

            @Override
            public Set<String> shardColumnOfPrimaryKey(TableId tableId) throws SQLException {
                return connection.readShardColumnOfPrimaryKey(tableId);
            }
        };
    }

    /** Reads the catalog when the first table has a computed column, and then once for all tables. */
    private static ComputedColumns ofAllTables(CockroachDBConnection connection) {
        return new ComputedColumns() {

            private Map<TableId, Set<String>> virtualByTable;
            private Map<TableId, String> shardColumnByTable;

            @Override
            public Set<String> virtualColumnsOf(TableId tableId) throws SQLException {
                if (virtualByTable == null) {
                    virtualByTable = connection.readVirtualColumns();
                }
                return virtualByTable.getOrDefault(withoutCatalog(tableId), Set.of());
            }

            @Override
            public Set<String> shardColumnOfPrimaryKey(TableId tableId) throws SQLException {
                if (shardColumnByTable == null) {
                    shardColumnByTable = connection.readShardColumnsOfPrimaryKeys();
                }
                final String shardColumn = shardColumnByTable.get(withoutCatalog(tableId));
                return shardColumn == null ? Set.of() : Set.of(shardColumn);
            }

            private TableId withoutCatalog(TableId tableId) {
                return new TableId(null, tableId.schema(), tableId.table());
            }
        };
    }

    /**
     * Removes the virtual computed columns whose values no event carries.
     *
     * @param table the table as CockroachDB describes it, with every column of the primary index in its
     *            primary key
     * @param virtualColumns the names of its virtual computed columns
     * @param shardColumns the name of the shard column of a hash-sharded primary key
     * @return the table without its virtual columns, except the ones of the primary index that are no shard
     *         column
     */
    static Table withoutColumnsThatNoEventCarries(Table table, Set<String> virtualColumns, Set<String> shardColumns) {
        final List<String> primaryKey = table.primaryKeyColumnNames();
        final TableEditor editor = table.edit();
        for (String column : virtualColumns) {
            if (!primaryKey.contains(column) || shardColumns.contains(column)) {
                editor.removeColumn(column);
            }
        }
        return editor.create();
    }

    private void refreshSchemas() {
        clearSchemas();
        tableIds().forEach(this::refreshSchema);
    }

    public List<TableId> getDiscoveredTables() {
        return new ArrayList<>(tableIds());
    }

    @Override
    public void close() {
        LOGGER.info("Closing CockroachDBSchema");
        super.close();
    }
}
