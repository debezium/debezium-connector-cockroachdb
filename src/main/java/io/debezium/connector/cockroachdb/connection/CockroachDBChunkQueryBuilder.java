/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb.connection;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import io.debezium.pipeline.source.snapshot.incremental.DefaultChunkQueryBuilder;
import io.debezium.pipeline.source.snapshot.incremental.IncrementalSnapshotContext;
import io.debezium.relational.Column;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.spi.schema.DataCollectionId;

/**
 * Builds the queries of an incremental snapshot for CockroachDB.
 *
 * <p>The queries name the columns to read. {@code SELECT *} leaves out the columns that CockroachDB hides, and
 * a hidden column can be part of the primary key: {@code rowid} in a table without a primary key, and
 * {@code crdb_region} in a {@code REGIONAL BY ROW} table. A chunk that does not return its key columns cannot
 * be read.</p>
 *
 * <p>A chunk query returns every value in the form in which a changefeed event carries it, so that a row of
 * an incremental snapshot and an event of the same row give the same record. CockroachDB encodes the value of
 * a changefeed event as JSON, and {@code to_json} is the same encoding. The JDBC driver returns other forms:
 * an array as {@code {1,2}} where the event has {@code [1,2]}, a spatial value as EWKB where the event has
 * GeoJSON, a time in the precision and the time zone of {@code java.sql}.</p>
 *
 * <p>The columns that bound the chunks are returned a second time, as text, because the query for the next
 * chunk gets them as parameters. CockroachDB reads its own text of a value as the same value, for every type
 * that a key can have, which the Java type that the driver returns for a column does not guarantee: a
 * {@code java.sql.Time} has no microseconds, and a {@code java.sql.Timestamp} is in the time zone of the JVM.
 * {@link CockroachDBConnection#rowToArray} puts the two forms of a row together, and
 * {@link CockroachDBConnection#setQueryColumnValue} binds the text.</p>
 *
 * <p>The values go through {@code to_json} in a query around the one that selects the rows of the chunk. In
 * one query, {@code ORDER BY "id"} would be ambiguous or would order by the JSON value, because the value and
 * the column have the same name.</p>
 *
 * @author Virag Tripathi
 */
public class CockroachDBChunkQueryBuilder<T extends DataCollectionId> extends DefaultChunkQueryBuilder<T> {

    /** The name of the rows that the inner query selects. */
    private static final String ROWS = "chunk";

    /** The columns that the inner query selects, while the query is built. */
    private String columnsOfRows;

    private final CockroachDBConnection connection;

    public CockroachDBChunkQueryBuilder(RelationalDatabaseConnectorConfig config, CockroachDBConnection connection) {
        super(config, connection);
        this.connection = connection;
    }

    /**
     * The statement of a chunk query. The incremental snapshot runs it once and gives up the table when it
     * fails, so the statement that this method returns runs the query again after an error that passes (see
     * {@link CockroachDBConnection#withRetries}): with a new statement, which has the bounds of the chunk and
     * belongs to the connection that is open by then.
     */
    @Override
    public PreparedStatement readTableChunkStatement(IncrementalSnapshotContext<T> context, Table table, String sql) throws SQLException {
        final ChunkStatement statement = new ChunkStatement(context, table, sql, super.readTableChunkStatement(context, table, sql));
        return (PreparedStatement) Proxy.newProxyInstance(CockroachDBChunkQueryBuilder.class.getClassLoader(),
                new Class<?>[]{ PreparedStatement.class }, statement);
    }

    @Override
    public String buildChunkQuery(IncrementalSnapshotContext<T> context, Table table, int limit, Optional<String> additionalCondition) {
        final List<Column> captured = capturedColumns(table);
        final List<Column> bounds = getQueryColumns(context, table);
        final String rows = selecting(namesOf(captured, bounds), () -> super.buildChunkQuery(context, table, limit, additionalCondition));
        final String values = Stream.concat(captured.stream().map(this::asChangefeedValue), bounds.stream().map(this::asText))
                .collect(Collectors.joining(", "));
        final String order = getOrderByColumns(context, table).stream().map(this::ofRows).collect(Collectors.joining(", "));
        return "SELECT " + values + " FROM (" + rows + ") AS " + ROWS + " ORDER BY " + order;
    }

    @Override
    public String buildMaxPrimaryKeyQuery(IncrementalSnapshotContext<T> context, Table table, Optional<String> additionalCondition) {
        final List<Column> bounds = getQueryColumns(context, table);
        final String row = selecting(namesOf(bounds, List.of()), () -> super.buildMaxPrimaryKeyQuery(context, table, additionalCondition));
        return "SELECT " + bounds.stream().map(this::asText).collect(Collectors.joining(", ")) + " FROM (" + row + ") AS " + ROWS;
    }

    /**
     * The columns that the inner query selects: the ones that the query that is being built has named.
     */
    @Override
    protected String buildProjection(Table table) {
        // Without a context the columns that bound the chunks are the ones of the record key.
        return columnsOfRows != null ? columnsOfRows : namesOf(capturedColumns(table), getQueryColumns(null, table));
    }

    /**
     * The columns whose values go into a record: every column of the table, or with a column filter the ones
     * that the filter accepts and the ones of the record key.
     */
    private List<Column> capturedColumns(Table table) {
        if (!connectorConfig.isColumnsFiltered()) {
            return table.columns();
        }
        final TableId tableId = table.id();
        final List<Column> recordKey = getQueryColumns(null, table);
        return table.columns().stream()
                .filter(column -> recordKey.contains(column)
                        || columnFilter.matches(tableId.catalog(), tableId.schema(), tableId.table(), column.name()))
                .collect(Collectors.toList());
    }

    private String selecting(String columns, Supplier<String> query) {
        columnsOfRows = columns;
        try {
            return query.get();
        }
        finally {
            columnsOfRows = null;
        }
    }

    /** The names of the columns, and of the other columns that are not among them. */
    private String namesOf(List<Column> columns, List<Column> others) {
        return Stream.concat(columns.stream(), others.stream().filter(column -> !columns.contains(column)))
                .map(this::quoted)
                .collect(Collectors.joining(", "));
    }

    private String asChangefeedValue(Column column) {
        return "to_json(" + ofRows(column) + ") AS " + quoted(column);
    }

    /**
     * The text of a column that bounds the chunks. A {@code TIMESTAMPTZ} has the text of its changefeed value,
     * which CockroachDB reads as the same value: the cast of a {@code TIMESTAMPTZ} to a string fails for a row
     * with {@code infinity} or {@code -infinity} ("exceeds supported timestamp bounds").
     */
    private String asText(Column column) {
        final String value = ofRows(column);
        return (isTimestampWithTimeZone(column) ? "to_json(" + value + ")#>>'{}'" : value + "::STRING") + " AS " + quoted(column);
    }

    private static boolean isTimestampWithTimeZone(Column column) {
        final String typeName = column.typeName() == null ? "" : column.typeName().toUpperCase(Locale.ROOT);
        return "TIMESTAMPTZ".equals(typeName) || "TIMESTAMP WITH TIME ZONE".equals(typeName);
    }

    private String ofRows(Column column) {
        return ROWS + "." + quoted(column);
    }

    /** Does what the statement of a chunk query does, and runs the query again after an error that passes. */
    private final class ChunkStatement implements InvocationHandler {

        private final IncrementalSnapshotContext<T> context;
        private final Table table;
        private final String sql;
        private PreparedStatement statement;
        private boolean hasRun;

        private ChunkStatement(IncrementalSnapshotContext<T> context, Table table, String sql, PreparedStatement statement) {
            this.context = context;
            this.table = table;
            this.sql = sql;
            this.statement = statement;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            if ("executeQuery".equals(method.getName()) && method.getParameterCount() == 0) {
                return connection.withRetries(this::run);
            }
            try {
                return method.invoke(statement, args);
            }
            catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }

        private ResultSet run() throws SQLException {
            if (hasRun) {
                // The statement that failed can belong to a connection that the driver has closed.
                try {
                    statement.close();
                }
                catch (SQLException e) {
                    // The next statement replaces it in any case.
                }
                statement = CockroachDBChunkQueryBuilder.super.readTableChunkStatement(context, table, sql);
            }
            hasRun = true;
            return statement.executeQuery();
        }
    }

    private String quoted(Column column) {
        return jdbcConnection.quoteIdentifier(column.name());
    }
}
