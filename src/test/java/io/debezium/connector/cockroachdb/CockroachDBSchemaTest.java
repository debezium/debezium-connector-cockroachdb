/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.cockroachdb.CockroachDBSchema.DefinitionRead;
import io.debezium.connector.cockroachdb.connection.CockroachDBConnection;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableEditor;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.spi.topic.TopicNamingStrategy;

/**
 * Unit tests for the form in which {@link CockroachDBSchema} registers a table that has virtual computed
 * columns (debezium/dbz#3246). The tables are as CockroachDB v25.4 describes them over JDBC.
 *
 * @author Virag Tripathi
 */
public class CockroachDBSchemaTest {

    @Test
    public void shardColumnOfAHashShardedIndexIsNotCaptured() {
        // CREATE TABLE events (id INT8 PRIMARY KEY, ts TIMESTAMP NOT NULL, v STRING, INDEX (ts) USING HASH)
        Table table = table(List.of("id"), "id", "ts", "v", "crdb_internal_ts_shard_16");

        Table captured = CockroachDBSchema.withoutColumnsThatNoEventCarries(table, Set.of("crdb_internal_ts_shard_16"), Set.of());

        assertThat(captured.retrieveColumnNames()).containsExactly("id", "ts", "v");
        assertThat(captured.primaryKeyColumnNames()).containsExactly("id");
    }

    @Test
    public void shardColumnOfAHashShardedPrimaryKeyIsNotCapturedAndNoPartOfTheKey() {
        // CREATE TABLE orders (id INT8 NOT NULL, v STRING, PRIMARY KEY (id) USING HASH)
        // The shard column is the last column of the table and the first column of the primary index.
        Table table = table(List.of("crdb_internal_id_shard_16", "id"), "id", "v", "crdb_internal_id_shard_16");

        Table captured = CockroachDBSchema.withoutColumnsThatNoEventCarries(table,
                Set.of("crdb_internal_id_shard_16"), Set.of("crdb_internal_id_shard_16"));

        assertThat(captured.retrieveColumnNames()).containsExactly("id", "v");
        assertThat(captured.primaryKeyColumnNames()).containsExactly("id");
    }

    @Test
    public void virtualColumnOfTheDeclaredPrimaryKeyStays() {
        // CREATE TABLE people (a INT8 NOT NULL, name STRING NOT NULL, lname STRING NOT NULL AS (lower(name)) VIRTUAL,
        // initial STRING AS (left(name, 1)) VIRTUAL, PRIMARY KEY (lname, a))
        Table table = table(List.of("lname", "a"), "a", "name", "lname", "initial");

        Table captured = CockroachDBSchema.withoutColumnsThatNoEventCarries(table, Set.of("lname", "initial"), Set.of());

        assertThat(captured.retrieveColumnNames()).containsExactly("a", "name", "lname");
        assertThat(captured.primaryKeyColumnNames()).containsExactly("lname", "a");
    }

    @Test
    public void regionColumnOfARegionalByRowTableStays() {
        // The region column is implicit in the primary index as well, and it is a stored column that every
        // event carries.
        Table table = table(List.of("crdb_region", "id"), "id", "v", "crdb_region", "crdb_internal_v_shard_16");

        Table captured = CockroachDBSchema.withoutColumnsThatNoEventCarries(table, Set.of("crdb_internal_v_shard_16"), Set.of());

        assertThat(captured.retrieveColumnNames()).containsExactly("id", "v", "crdb_region");
        assertThat(captured.primaryKeyColumnNames()).containsExactly("crdb_region", "id");
    }

    @Test
    public void regionColumnThatIsAVirtualColumnStays() {
        // CREATE TABLE accounts (id INT8 PRIMARY KEY, state STRING NOT NULL, region crdb_internal_region NOT NULL
        // AS (CASE WHEN state = 'CA' THEN 'us-west1' ELSE 'us-east1' END) VIRTUAL) LOCALITY REGIONAL BY ROW AS region
        // A row that moves to another region arrives as a create with the new region in the message key and
        // a delete with the old one, so the region is a part of the record key.
        Table table = table(List.of("region", "id"), "id", "state", "region");

        Table captured = CockroachDBSchema.withoutColumnsThatNoEventCarries(table, Set.of("region"), Set.of());

        assertThat(captured.retrieveColumnNames()).containsExactly("id", "state", "region");
        assertThat(captured.primaryKeyColumnNames()).containsExactly("region", "id");
    }

    @Test
    public void regionalByRowTableWithAHashShardedPrimaryKeyKeepsTheRegionAndLosesTheShardColumn() {
        // The same table with PRIMARY KEY (id) USING HASH: the primary index is (region, shard column, id).
        Table table = table(List.of("region", "crdb_internal_id_shard_8", "id"), "id", "state", "region", "crdb_internal_id_shard_8");

        Table captured = CockroachDBSchema.withoutColumnsThatNoEventCarries(table,
                Set.of("region", "crdb_internal_id_shard_8"), Set.of("crdb_internal_id_shard_8"));

        assertThat(captured.retrieveColumnNames()).containsExactly("id", "state", "region");
        assertThat(captured.primaryKeyColumnNames()).containsExactly("region", "id");
    }

    @Test
    public void storedShardColumnOfAnOlderHashShardedPrimaryKeyStays() {
        // A hash-sharded primary key from before CockroachDB v22.1 has a stored shard column, which every
        // event carries in the row and in the message key.
        Table table = table(List.of("crdb_internal_id_shard_8", "id"), "id", "v", "crdb_internal_id_shard_8");

        Table captured = CockroachDBSchema.withoutColumnsThatNoEventCarries(table, Set.of(), Set.of("crdb_internal_id_shard_8"));

        assertThat(captured).isEqualTo(table);
    }

    @Test
    public void positionsOfTheRemainingColumnsHaveNoGaps() {
        // The values of a row are found by the position of a column.
        Table table = table(List.of("id"), "id", "crdb_internal_a_shard_16", "a", "crdb_internal_b_shard_8", "b");

        Table captured = CockroachDBSchema.withoutColumnsThatNoEventCarries(table,
                Set.of("crdb_internal_a_shard_16", "crdb_internal_b_shard_8"), Set.of());

        assertThat(captured.retrieveColumnNames()).containsExactly("id", "a", "b");
        assertThat(captured.columns()).extracting(Column::position).containsExactly(1, 2, 3);
    }

    @Test
    public void tableWithoutVirtualColumnsStaysAsItIs() {
        Table table = table(List.of("id"), "id", "v", "total");

        Table captured = CockroachDBSchema.withoutColumnsThatNoEventCarries(table, Set.of(), Set.of());

        assertThat(captured).isEqualTo(table);
    }

    private static Table table(List<String> primaryKey, String... columns) {
        TableEditor editor = Table.editor().tableId(new TableId("demodb", "public", "t"));
        for (String column : columns) {
            editor.addColumn(Column.editor().name(column).type("INT8").jdbcType(Types.BIGINT).optional(false).create());
        }
        return editor.setPrimaryKeyNames(primaryKey).create();
    }

    // ---------------------------------------------------------------------------------------
    // The time at which the definition of a table was read (debezium/dbz#3256)
    // ---------------------------------------------------------------------------------------

    private static final TableId ORDERS = new TableId("testdb", "public", "orders");
    private static final TableId ITEMS = new TableId("testdb", "public", "items");
    private static final String CLUSTER_TIME = "1700000000000000000.0000000000";

    @Test
    public void refreshingATableRecordsTheClusterTimeFromBeforeTheRead() throws Exception {
        CockroachDBSchema schema = schema();
        Connection session = sessionAt(CLUSTER_TIME);
        CockroachDBConnection connection = connectionWith(session, ORDERS);
        long before = System.nanoTime();

        Table table = schema.refreshTable(connection, ORDERS);

        assertThat(table.retrieveColumnNames()).containsExactly("id", "v");
        assertThat(schema.tableFor(ORDERS)).isEqualTo(table);
        DefinitionRead read = schema.definitionReadOf(ORDERS);
        assertThat(read.clusterTime()).isEqualByComparingTo(new BigDecimal(CLUSTER_TIME));
        assertThat(read.nanoTime()).isBetween(before, System.nanoTime());
        // An event that was written between the two would otherwise count as older than a definition that
        // does not have its columns.
        InOrder order = inOrder(session, connection);
        order.verify(session).createStatement();
        order.verify(connection).readSchema(any(Tables.class), isNull(), isNull(), any(), isNull(), anyBoolean());
    }

    @Test
    public void refreshingATableWithoutAClusterTimeRecordsThatItIsNotKnown() throws Exception {
        CockroachDBSchema schema = schema();
        Connection session = mock(Connection.class);
        Statement statement = mock(Statement.class);
        when(session.getAutoCommit()).thenReturn(true);
        when(session.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString())).thenThrow(new SQLException("cluster_logical_timestamp(): unsupported"));
        CockroachDBConnection connection = connectionWith(session, ORDERS);

        Table table = schema.refreshTable(connection, ORDERS);

        assertThat(schema.tableFor(ORDERS)).isEqualTo(table);
        assertThat(schema.definitionReadOf(ORDERS).clusterTime()).isNull();
    }

    @Test
    public void refreshingATableOverAnotherSessionRecordsNoClusterTime() throws Exception {
        // The driver has opened a new connection between the two, to a node whose clock can be behind.
        CockroachDBSchema schema = schema();
        Connection first = sessionAt(CLUSTER_TIME);
        Connection second = sessionAt("1700000000000000000.0000000007");
        CockroachDBConnection connection = connectionWith(first, ORDERS);
        when(connection.connection()).thenReturn(first, second);

        schema.refreshTable(connection, ORDERS);

        assertThat(schema.tableFor(ORDERS)).isNotNull();
        assertThat(schema.definitionReadOf(ORDERS).clusterTime()).isNull();
    }

    @Test
    public void refreshingATableThatFailsKeepsWhatWasRecorded() throws Exception {
        CockroachDBSchema schema = schema();
        schema.refreshTable(connectionWith(sessionAt(CLUSTER_TIME), ORDERS), ORDERS);
        DefinitionRead recorded = schema.definitionReadOf(ORDERS);

        CockroachDBConnection broken = connectionWith(sessionAt("1700000000000000009.0000000000"), ORDERS);
        doThrow(new SQLException("An I/O error occurred while sending to the backend.", "08006"))
                .when(broken).readSchema(any(Tables.class), isNull(), isNull(), any(), isNull(), anyBoolean());
        assertThatThrownBy(() -> schema.refreshTable(broken, ORDERS)).isInstanceOf(SQLException.class);
        assertThat(schema.definitionReadOf(ORDERS)).isSameAs(recorded);

        // A table that no longer exists keeps its definition as well.
        CockroachDBConnection without = connectionWith(sessionAt("1700000000000000009.0000000000"));
        assertThat(schema.refreshTable(without, ORDERS)).isNull();
        assertThat(schema.definitionReadOf(ORDERS)).isSameAs(recorded);
    }

    @Test
    public void initializingRecordsTheClusterTimeForEveryTable() throws Exception {
        CockroachDBSchema schema = schema();
        Connection session = sessionAt(CLUSTER_TIME);
        CockroachDBConnection connection = connectionWith(session, ORDERS, ITEMS);

        schema.initialize(connection);

        assertThat(schema.getDiscoveredTables()).containsExactlyInAnyOrder(ORDERS, ITEMS);
        assertThat(schema.definitionReadOf(ORDERS).clusterTime()).isEqualByComparingTo(new BigDecimal(CLUSTER_TIME));
        assertThat(schema.definitionReadOf(ITEMS)).isEqualTo(schema.definitionReadOf(ORDERS));
        InOrder order = inOrder(session, connection);
        order.verify(session).createStatement();
        order.verify(connection).readSchema(any(Tables.class), isNull(), isNull(), any(), isNull(), anyBoolean());
    }

    @Test
    public void aDefinitionThatIsRegisteredWithoutAReadHasNoTime() throws Exception {
        CockroachDBSchema schema = schema();
        schema.refreshTable(connectionWith(sessionAt(CLUSTER_TIME), ORDERS), ORDERS);

        // The incremental snapshot registers a table that it has read itself.
        schema.refresh(schema.tableFor(ORDERS).edit().removeColumn("v").create());

        assertThat(schema.tableFor(ORDERS).retrieveColumnNames()).containsExactly("id");
        assertThat(schema.definitionReadOf(ORDERS)).isNull();
    }

    @Test
    public void aTableThatWasNeverReadHasNoTime() {
        assertThat(schema().definitionReadOf(ORDERS)).isNull();
    }

    // ---------------------------------------------------------------------------------------
    // The catalog reads for virtual computed columns (debezium/dbz#3246). A read for one table
    // takes as long as a read for all tables of the database, so the read of all table
    // definitions reads the catalog once.
    // ---------------------------------------------------------------------------------------

    private static final String SHARD_COLUMN = "crdb_internal_id_shard_8";

    @Test
    public void initializingReadsTheVirtualColumnsOfAllTablesAtOnce() throws Exception {
        CockroachDBSchema schema = schema();
        CockroachDBConnection connection = connectionWithHashShardedKeys(sessionAt(CLUSTER_TIME), ORDERS, ITEMS);
        when(connection.readVirtualColumns()).thenReturn(Map.of(
                new TableId(null, "public", "orders"), Set.of(SHARD_COLUMN),
                new TableId(null, "public", "items"), Set.of(SHARD_COLUMN),
                new TableId(null, "public", "not_captured"), Set.of("w")));
        when(connection.readShardColumnsOfPrimaryKeys()).thenReturn(Map.of(
                new TableId(null, "public", "orders"), SHARD_COLUMN,
                new TableId(null, "public", "items"), SHARD_COLUMN));

        schema.initialize(connection);

        for (TableId tableId : List.of(ORDERS, ITEMS)) {
            assertThat(schema.tableFor(tableId).retrieveColumnNames()).containsExactly("id", "v");
            assertThat(schema.tableFor(tableId).primaryKeyColumnNames()).containsExactly("id");
            assertThat(schema.messageKeyColumnsOf(tableId)).containsExactly(SHARD_COLUMN, "id");
        }
        verify(connection, times(1)).readVirtualColumns();
        verify(connection, times(1)).readShardColumnsOfPrimaryKeys();
        verify(connection, never()).readVirtualColumns(any(TableId.class));
        verify(connection, never()).readShardColumnOfPrimaryKey(any(TableId.class));
    }

    @Test
    public void initializingReadsNoVirtualColumnsWhenNoTableHasAComputedColumn() throws Exception {
        CockroachDBSchema schema = schema();
        CockroachDBConnection connection = connectionWith(sessionAt(CLUSTER_TIME), ORDERS, ITEMS);

        schema.initialize(connection);

        verify(connection, never()).readVirtualColumns();
        verify(connection, never()).readShardColumnsOfPrimaryKeys();
    }

    @Test
    public void refreshingATableReadsTheVirtualColumnsOfThatTable() throws Exception {
        CockroachDBSchema schema = schema();
        CockroachDBConnection connection = connectionWithHashShardedKeys(sessionAt(CLUSTER_TIME), ORDERS);
        when(connection.readVirtualColumns(ORDERS)).thenReturn(Set.of(SHARD_COLUMN));
        when(connection.readShardColumnOfPrimaryKey(ORDERS)).thenReturn(Set.of(SHARD_COLUMN));

        Table table = schema.refreshTable(connection, ORDERS);

        assertThat(table.retrieveColumnNames()).containsExactly("id", "v");
        assertThat(table.primaryKeyColumnNames()).containsExactly("id");
        verify(connection, never()).readVirtualColumns();
        verify(connection, never()).readShardColumnsOfPrimaryKeys();
    }

    /**
     * A connection over the given session whose catalog has the given tables, each as CockroachDB describes a
     * table with a hash-sharded primary key over JDBC: the shard column is a computed column and the first
     * column of the primary key.
     */
    private static CockroachDBConnection connectionWithHashShardedKeys(Connection session, TableId... tableIds) throws SQLException {
        Column shardColumn = Column.editor().name(SHARD_COLUMN).type("INT8").jdbcType(Types.BIGINT).optional(false).generated(true).position(1).create();
        CockroachDBConnection connection = mock(CockroachDBConnection.class);
        when(connection.connection()).thenReturn(session);
        when(connection.isConnected()).thenReturn(true);
        doAnswer(call -> {
            Tables tables = call.getArgument(0);
            Tables.TableFilter filter = call.getArgument(3);
            for (TableId tableId : tableIds) {
                if (filter == null || filter.isIncluded(tableId)) {
                    tables.overwriteTable(Table.editor()
                            .tableId(tableId)
                            .addColumn(shardColumn)
                            .addColumn(Column.editor().name("id").type("INT8").jdbcType(Types.BIGINT).optional(false).position(2).create())
                            .addColumn(Column.editor().name("v").type("STRING").jdbcType(Types.VARCHAR).optional(true).position(3).create())
                            .setPrimaryKeyNames(SHARD_COLUMN, "id")
                            .create());
                }
            }
            return null;
        }).when(connection).readSchema(any(Tables.class), isNull(), isNull(), any(), isNull(), anyBoolean());
        return connection;
    }

    @SuppressWarnings("unchecked")
    private static CockroachDBSchema schema() {
        Configuration config = Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "test")
                .with("database.hostname", "localhost")
                .with("database.user", "root")
                .with("database.dbname", "testdb")
                .build();
        CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);
        TopicNamingStrategy<TableId> topicNamingStrategy = connectorConfig.getTopicNamingStrategy(CommonConnectorConfig.TOPIC_NAMING_STRATEGY);
        return new CockroachDBSchema(new CockroachDBTaskContext(config, connectorConfig), topicNamingStrategy,
                new CockroachDBValueConverterProvider(connectorConfig.binaryHandlingMode()));
    }

    /** A session in which the cluster has the given time. */
    private static Connection sessionAt(String clusterTime) throws SQLException {
        Connection session = mock(Connection.class);
        Statement statement = mock(Statement.class);
        ResultSet result = mock(ResultSet.class);
        when(session.getAutoCommit()).thenReturn(true);
        when(session.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString())).thenReturn(result);
        when(result.next()).thenReturn(true, false);
        when(result.getString(1)).thenReturn(clusterTime);
        return session;
    }

    /** A connection over the given session whose catalog has the given tables, each with the columns id and v. */
    private static CockroachDBConnection connectionWith(Connection session, TableId... tableIds) throws SQLException {
        CockroachDBConnection connection = mock(CockroachDBConnection.class);
        when(connection.connection()).thenReturn(session);
        when(connection.isConnected()).thenReturn(true);
        doAnswer(call -> {
            Tables tables = call.getArgument(0);
            Tables.TableFilter filter = call.getArgument(3);
            for (TableId tableId : tableIds) {
                if (filter == null || filter.isIncluded(tableId)) {
                    tables.overwriteTable(Table.editor()
                            .tableId(tableId)
                            .addColumn(Column.editor().name("id").type("INT8").jdbcType(Types.BIGINT).optional(false).position(1).create())
                            .addColumn(Column.editor().name("v").type("STRING").jdbcType(Types.VARCHAR).optional(true).position(2).create())
                            .setPrimaryKeyNames("id")
                            .create());
                }
            }
            return null;
        }).when(connection).readSchema(any(Tables.class), isNull(), isNull(), any(), isNull(), anyBoolean());
        return connection;
    }
}
