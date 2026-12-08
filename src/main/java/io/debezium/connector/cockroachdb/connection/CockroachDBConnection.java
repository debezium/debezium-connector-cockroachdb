/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb.connection;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.debezium.connector.cockroachdb.CockroachDBChangeRecordEmitter;
import io.debezium.connector.cockroachdb.CockroachDBConnectorConfig;
import io.debezium.connector.cockroachdb.SnapshotKeyValue;
import io.debezium.connector.cockroachdb.serialization.ChangefeedJsonMapper;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.source.snapshot.incremental.ChunkQueryBuilder;
import io.debezium.relational.Column;
import io.debezium.relational.ColumnEditor;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.relational.Tables.ColumnNameFilter;
import io.debezium.relational.Tables.TableFilter;
import io.debezium.spi.schema.DataCollectionId;
import io.debezium.util.ColumnUtils;

/**
 * Manages JDBC connections to CockroachDB extending Debezium's {@link JdbcConnection}.
 * Preserves CockroachDB-specific retry logic for transient errors (serialization failures,
 * deadlocks, connection failures) while inheriting the full JdbcConnection API needed
 * by the incremental snapshot framework.
 *
 * @author Virag Tripathi
 */
public class CockroachDBConnection extends JdbcConnection {

    private static final Logger LOGGER = LoggerFactory.getLogger(CockroachDBConnection.class);

    private static final String SERIALIZATION_FAILURE = "40001";
    private static final String STATEMENT_COMPLETION_UNKNOWN = "40003";
    private static final String DEADLOCK_DETECTED = "40P01";
    private static final String ADMIN_SHUTDOWN = "57P01";
    private static final String QUERY_CANCELED = "57014";
    private static final String CONNECTION_EXCEPTION_CLASS_PREFIX = "08";
    private static final String SYNTAX_ERROR = "42601";

    /**
     * How CockroachDB reports the operator {@code OPERATOR(pg_catalog.~~)} when its parser does not know it.
     */
    private static final String NAME_OPERATOR_ERROR_TEXT = "at or near \"~\": syntax error";

    private static final String NAME_LOOKUP_HINT = "This CockroachDB version does not accept the operator OPERATOR(pg_catalog.~~), "
            + "which the PostgreSQL JDBC driver uses to look up tables and columns by name. "
            + "Upgrade CockroachDB to a release that accepts the operator. CockroachDB reports: ";

    /**
     * The virtual computed columns of a table. The catalog marks a virtual computed column with {@code v} and
     * a stored one with {@code s}.
     */
    private static final String VIRTUAL_COLUMNS_QUERY = "SELECT a.attname FROM pg_catalog.pg_attribute a "
            + "JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
            + "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            + "WHERE n.nspname = ? AND c.relname = ? AND c.relkind = 'r' "
            + "AND a.attgenerated = 'v' AND a.attnum > 0 AND NOT a.attisdropped";

    /**
     * The columns of a table: also the ones that CockroachDB hides, and not a column that a statement is
     * dropping, which CockroachDB lists no longer from the start of the statement.
     */
    private static final String COLUMNS_QUERY = "SELECT a.attname FROM pg_catalog.pg_attribute a "
            + "JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
            + "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            + "WHERE n.nspname = ? AND c.relname = ? AND c.relkind = 'r' "
            + "AND a.attnum > 0 AND NOT a.attisdropped";

    /**
     * The shard column of a hash-sharded primary key. The primary index has the columns that CockroachDB adds
     * in front of the declared primary key: the columns by which the table is partitioned, such as the region
     * of a {@code REGIONAL BY ROW} table, and after them the shard column. So the shard column is the last
     * of the added columns of a primary index that is hash-sharded. The definition of the index says whether
     * it is. The query reads {@code pg_catalog} and {@code information_schema} only: CockroachDB v26.4
     * refuses {@code crdb_internal} to a session.
     */
    private static final String SHARD_COLUMN_OF_PRIMARY_KEY_QUERY = "SELECT s.column_name FROM information_schema.statistics s "
            + "JOIN pg_catalog.pg_namespace n ON n.nspname = s.table_schema "
            + "JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = s.table_name "
            + "JOIN pg_catalog.pg_index i ON i.indrelid = c.oid AND i.indisprimary "
            + "JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid AND ic.relname = s.index_name "
            + "WHERE s.table_schema = ? AND s.table_name = ? AND s.implicit = 'YES' "
            + "AND pg_catalog.pg_get_indexdef(i.indexrelid) LIKE '%) USING HASH%' "
            + "ORDER BY s.seq_in_index DESC LIMIT 1";

    /**
     * The virtual computed columns of every table of the database. The catalog of CockroachDB has no index on
     * the names of tables, so a statement for one table reads the catalog of all tables, and the read of all
     * table definitions asks once for all of them. The hash joins read each catalog table once.
     */
    private static final String ALL_VIRTUAL_COLUMNS_QUERY = "SELECT n.nspname, c.relname, a.attname FROM pg_catalog.pg_attribute a "
            + "INNER HASH JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
            + "INNER HASH JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            + "WHERE c.relkind = 'r' AND a.attgenerated = 'v' AND a.attnum > 0 AND NOT a.attisdropped "
            + "ORDER BY a.attnum";

    /**
     * The shard column of the hash-sharded primary key of every table of the database that has such a key, see
     * {@link #SHARD_COLUMN_OF_PRIMARY_KEY_QUERY}. The hash joins read each catalog table once. Without them
     * CockroachDB v26.4.2 takes 3.3 seconds for 2000 tables with such a key, with them 0.2 seconds.
     */
    private static final String ALL_SHARD_COLUMNS_OF_PRIMARY_KEYS_QUERY = "SELECT DISTINCT ON (s.table_schema, s.table_name) "
            + "s.table_schema, s.table_name, s.column_name FROM information_schema.statistics s "
            + "INNER HASH JOIN pg_catalog.pg_namespace n ON n.nspname = s.table_schema "
            + "INNER HASH JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = s.table_name "
            + "INNER HASH JOIN pg_catalog.pg_index i ON i.indrelid = c.oid AND i.indisprimary "
            + "INNER HASH JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid AND ic.relname = s.index_name "
            + "WHERE s.implicit = 'YES' AND pg_catalog.pg_get_indexdef(i.indexrelid) LIKE '%) USING HASH%' "
            + "ORDER BY s.table_schema, s.table_name, s.seq_in_index DESC";

    /**
     * The settings of the session in which the chunk queries of an incremental snapshot run. A session starts
     * with the time zone of the JVM, which the driver sets, and with the defaults of the role and the
     * database, and the statements of {@code database.initial.statements} can change every setting.
     * <ul>
     * <li>{@code to_json} writes a {@code TIMESTAMPTZ} in the time zone of the session and an {@code INTERVAL}
     * in its interval style, and a changefeed writes them in UTC and in the style {@code postgres}.</li>
     * <li>The order of {@code NULL} is the one that {@link #nullsSortLast()} reports.</li>
     * <li>The text of a {@code FLOAT} that bounds a chunk has every digit of the value only when
     * {@code extra_float_digits} is positive. Otherwise CockroachDB rounds the text to 15 digits, or 6 for a
     * {@code FLOAT4}, and reads it as another value.</li>
     * <li>The text of a {@code BYTES} value that bounds a chunk follows {@code bytea_output}. CockroachDB reads
     * the text of the modes {@code hex} and {@code escape} as the same value, and the text of the mode
     * {@code base64} as another one.</li>
     * </ul>
     */
    private static final String CHUNK_QUERY_SESSION = "SET TIME ZONE 'UTC'; SET intervalstyle = 'postgres'; SET null_ordered_last = false; "
            + "SET extra_float_digits = 3; SET bytea_output = 'hex'";

    /** Reads the current timestamp of the cluster. */
    private static final String CLUSTER_TIMESTAMP_QUERY = "SELECT cluster_logical_timestamp()::STRING";

    /** The type of a value that a chunk query returns in the form of a changefeed event. */
    private static final String CHANGEFEED_VALUE_TYPE = "jsonb";

    /** Reads a value as the connector reads a changefeed event. */
    private static final ObjectMapper CHANGEFEED_VALUES = ChangefeedJsonMapper.create();

    private final CockroachDBConnectorConfig connectorConfig;

    /** Whether this connection runs the queries of an incremental snapshot. */
    private final boolean chunkQueries;

    /** Which columns of the result that is being read have the form of a changefeed event. */
    private ResultForm resultForm;

    /**
     * Creates a CockroachDB-specific connection factory that handles SSL configuration,
     * CockroachDB-specific retry logic for transient errors, and connection validation.
     */
    private static ConnectionFactory createConnectionFactory(CockroachDBConnectorConfig config) {
        return jdbcConfig -> {
            String url = buildConnectionUrl(config);
            Properties props = buildConnectionProperties(config);

            int maxRetries = config.getConnectionMaxRetries();
            int attempts = 0;
            SQLException lastException = null;

            while (attempts < maxRetries) {
                try {
                    LOGGER.info("Connecting to CockroachDB (attempt {}/{}): {}:{}",
                            attempts + 1, maxRetries, config.getHostname(), config.getPort());
                    Connection conn = DriverManager.getConnection(url, props);
                    LOGGER.info("Successfully connected to CockroachDB");
                    return conn;
                }
                catch (SQLException e) {
                    lastException = e;
                    attempts++;
                    if (!isTransientError(e) || attempts >= maxRetries) {
                        break;
                    }
                    try {
                        long retryDelay = config.getConnectionRetryDelayMs() * attempts;
                        LOGGER.warn("Transient connection error (attempt {}/{}): {}. Retrying in {}ms...",
                                attempts, maxRetries, e.getMessage(), retryDelay);
                        Thread.sleep(retryDelay);
                    }
                    catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new SQLException("Connection interrupted", ie);
                    }
                }
            }

            LOGGER.error("Failed to connect to CockroachDB after {} attempts", maxRetries);
            throw lastException != null ? lastException : new SQLException("Failed to connect to CockroachDB");
        };
    }

    public CockroachDBConnection(CockroachDBConnectorConfig config) {
        this(config, createConnectionFactory(config), false);
    }

    CockroachDBConnection(CockroachDBConnectorConfig config, ConnectionFactory connectionFactory, boolean chunkQueries) {
        super(config.getJdbcConfig(), connectionFactory, "\"", "\"");
        this.connectorConfig = config;
        this.chunkQueries = chunkQueries;
    }

    /**
     * Creates the connection that runs the queries of an incremental snapshot. Its chunk queries return the
     * values in the form of a changefeed event, which depends on settings of the session, so every session of
     * this connection has those settings. An additional condition of the snapshot is part of a chunk query,
     * so CockroachDB evaluates it with these settings.
     */
    public static CockroachDBConnection forChunkQueries(CockroachDBConnectorConfig config) {
        return new CockroachDBConnection(config, createConnectionFactory(config), true);
    }

    /**
     * CockroachDB orders {@code NULL} before every value in ascending order, unlike PostgreSQL. The session
     * setting {@code null_ordered_last} changes that, and the connection for chunk queries sets it to the
     * default.
     */
    @Override
    public Optional<Boolean> nullsSortLast() {
        return Optional.of(false);
    }

    /**
     * The PostgreSQL JDBC driver reports an {@code INT2}, {@code INT4} or {@code INT8} column whose default takes
     * its value from a sequence under the name {@code smallserial}, {@code serial} or {@code bigserial}: a column
     * with {@code DEFAULT nextval(...)}, an identity column, and a {@code SERIAL} column that was created under
     * {@code serial_normalization = 'sql_sequence'}. The column gets the name that the driver reports for a column
     * of its integer type without such a default, so that it has the schema and the values of that type.
     */
    @Override
    protected ColumnEditor overrideColumn(ColumnEditor column) {
        final String integerType = integerTypeOfSequenceColumn(column.typeName(), column.jdbcType());
        return integerType == null ? column : column.type(integerType);
    }

    /**
     * The name of the integer type of a column that the driver reports under the name of a serial type, or
     * null for any other column. The JDBC type tells such a column from one of a user-defined type that has
     * the same name.
     */
    private static String integerTypeOfSequenceColumn(String typeName, int jdbcType) {
        if (typeName == null) {
            return null;
        }
        switch (typeName.toLowerCase(Locale.ROOT)) {
            case "smallserial":
                return jdbcType == Types.SMALLINT ? "int2" : null;
            case "serial":
                return jdbcType == Types.INTEGER ? "int4" : null;
            case "bigserial":
                return jdbcType == Types.BIGINT ? "int8" : null;
            default:
                return null;
        }
    }

    /**
     * Opens a new connection when there is none, or when the driver has closed the one that there was, which
     * it does after an I/O error. The statements that this object keeps prepared belong to the closed
     * connection and fail from then on, so they are released first. The connection for chunk queries sets its
     * session after the statements of {@code database.initial.statements}, and a connection on which that
     * fails is closed: without the settings a chunk query returns other values.
     */
    @Override
    public synchronized Connection connection(boolean executeOnConnect) throws SQLException {
        if (isConnected()) {
            return super.connection(executeOnConnect);
        }
        close();
        if (!chunkQueries) {
            return super.connection(executeOnConnect);
        }
        try {
            final Connection connection = super.connection(executeOnConnect);
            try (Statement statement = connection.createStatement()) {
                statement.execute(CHUNK_QUERY_SESSION);
            }
            return connection;
        }
        catch (SQLException | RuntimeException e) {
            try {
                close();
            }
            catch (SQLException | RuntimeException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw e;
        }
    }

    /**
     * Runs a query of an incremental snapshot, and runs it again when it fails with an error that passes: the
     * connection is lost, the node shuts down, or CockroachDB asks the client to run the transaction again
     * (see {@link #isTransientError}). A query that CockroachDB cancels together with its session has lost its
     * connection as well (see {@link #isCanceledWithItsSession}). The incremental snapshot gives up a table
     * whose query fails, so without another attempt one such error would end the snapshot of the table. The
     * query runs again up to {@code connection.max.retries} times, after {@code connection.retry.delay.ms}
     * multiplied by the number of the attempt. Before it runs again there is a connection: one that cannot be
     * opened has had the attempts of {@link #createConnectionFactory}, and its failure ends the query.
     */
    public <T> T withRetries(SnapshotQuery<T> query) throws SQLException {
        final int retries = connectorConfig.getConnectionMaxRetries();
        for (int attempt = 1;; attempt++) {
            try {
                return query.run();
            }
            catch (SQLException e) {
                if (attempt > retries || !(isTransientError(e) || isCanceledWithItsSession(e))) {
                    throw e;
                }
                final long delay = connectorConfig.getConnectionRetryDelayMs() * attempt;
                LOGGER.warn("A query of the incremental snapshot failed (attempt {} of {}) with an error that can pass: {}. "
                        + "Running it again in {} ms.", attempt, retries + 1, e.getMessage(), delay);
                try {
                    Thread.sleep(delay);
                }
                catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
                connection();
            }
        }
    }

    /**
     * CockroachDB can answer the query of a session that it closes, after {@code CANCEL SESSION} or while the
     * node drains, with "query execution canceled" before it ends the connection (debezium/dbz#3272). The
     * driver reports that error and closes the connection, so the query has lost its connection like one that
     * fails with an I/O error. A query that is canceled alone, by {@code CANCEL QUERY} or by a statement
     * timeout, keeps its connection and does not run again.
     */
    private boolean isCanceledWithItsSession(SQLException e) {
        if (!QUERY_CANCELED.equals(e.getSQLState())) {
            return false;
        }
        try {
            return !isConnected();
        }
        catch (SQLException unknown) {
            e.addSuppressed(unknown);
            return false;
        }
    }

    /** A query of an incremental snapshot, which can run again. */
    @FunctionalInterface
    public interface SnapshotQuery<T> {
        T run() throws SQLException;
    }

    /**
     * Runs a query, which for the connection of an incremental snapshot is the one for the last key of a
     * table. That connection runs it again after an error that passes, see {@link #withRetries}.
     */
    @Override
    public <T> T queryAndMap(String query, StatementFactory statementFactory, ResultSetMapper<T> mapper) throws SQLException {
        if (!chunkQueries) {
            return super.queryAndMap(query, statementFactory, mapper);
        }
        return withRetries(() -> super.queryAndMap(query, statementFactory, mapper));
    }

    /**
     * Runs a statement that this object keeps prepared, such as the one that writes a window signal of an
     * incremental snapshot. A statement that is prepared already is used without a look at the connection,
     * so this method looks first: {@link #connection(boolean)} releases the statements of a connection that
     * the driver has closed.
     */
    @Override
    public JdbcConnection prepareUpdate(String stmt, StatementPreparer preparer) throws SQLException {
        connection();
        return super.prepareUpdate(stmt, preparer);
    }

    /**
     * Runs a query that this object keeps prepared, on a connection that is open. See {@link #prepareUpdate}.
     */
    @Override
    public <T> T prepareQueryAndMap(String preparedQueryString, StatementPreparer preparer, ResultSetMapper<T> mapper) throws SQLException {
        connection();
        return super.prepareQueryAndMap(preparedQueryString, preparer, mapper);
    }

    /**
     * Puts a row of a chunk query together. Such a query returns a column in the form of a changefeed event,
     * which is the JSON type, and the columns that bound the chunks a second time as text (see
     * {@link CockroachDBChunkQueryBuilder}). The values of the row are the ones that the connector reads from
     * a changefeed event of the same row, so both give the same record. A column that bounds the chunks has
     * both forms as a {@link SnapshotKeyValue}: the record has its value, and the next chunk query its text.
     * <p>The row has a place for every column of the table, also for a column that the query did not return:
     * a chunk query leaves out a column that the table has lost since the connector read its definition, and
     * the record of the row has the fields of that definition.
     */
    @Override
    public Object[] rowToArray(Table table, ResultSet rs, ColumnUtils.ColumnArray columnArray) throws SQLException {
        final Column[] columns = columnArray.getColumns();
        final ResultForm form = resultForm(table, rs, columnArray);
        final boolean[] changefeedValue = form.changefeedValue;
        final Object[] row = new Object[form.rowSize];
        final ObjectNode image = CHANGEFEED_VALUES.createObjectNode();
        final List<Column> imageColumns = new ArrayList<>(columns.length);
        for (int i = 0; i < columns.length; i++) {
            if (!changefeedValue[i]) {
                row[columns[i].position() - 1] = getColumnValue(rs, i + 1, columns[i], table);
                continue;
            }
            final String json = rs.getString(i + 1);
            if (json != null) {
                try {
                    image.set(columns[i].name(), CHANGEFEED_VALUES.readTree(json));
                }
                catch (IOException e) {
                    throw new SQLException("Cannot read the value of column '" + columns[i].name() + "' of table " + table.id()
                            + ", which the chunk query returned as JSON", e);
                }
            }
            imageColumns.add(columns[i]);
        }
        final Object[] values = CockroachDBChangeRecordEmitter.extractColumnValues(image, imageColumns);
        for (int i = 0; i < values.length; i++) {
            final int index = imageColumns.get(i).position() - 1;
            final Object bound = row[index];
            row[index] = bound == null ? values[i] : new SnapshotKeyValue(values[i], bound);
        }
        return row;
    }

    private ResultForm resultForm(Table table, ResultSet rs, ColumnUtils.ColumnArray columnArray) throws SQLException {
        ResultForm form = resultForm;
        // The rows of one result come with the same column array.
        if (form == null || form.columnArray != columnArray) {
            final ResultSetMetaData metaData = rs.getMetaData();
            final boolean[] changefeedValue = new boolean[metaData.getColumnCount()];
            for (int i = 0; i < changefeedValue.length; i++) {
                changefeedValue[i] = CHANGEFEED_VALUE_TYPE.equalsIgnoreCase(metaData.getColumnTypeName(i + 1));
            }
            int rowSize = columnArray.getGreatestColumnPosition();
            for (Column column : table.columns()) {
                rowSize = Math.max(rowSize, column.position());
            }
            form = new ResultForm(columnArray, changefeedValue, rowSize);
            resultForm = form;
        }
        return form;
    }

    /**
     * Binds a bound of a chunk. The chunk queries return the bounds as text, and CockroachDB reads a parameter
     * without a type as the type of the column that the query compares it with. A text that is bound as a
     * string is a {@code VARCHAR}, which CockroachDB does not compare with a column of an enumerated type such
     * as the region of a {@code REGIONAL BY ROW} table, nor with a collated string. The offsets keep the
     * bounds of a running snapshot as text as well, so a snapshot that continues after a restart binds them
     * the same way. A value of another class is bound as the incremental snapshot of every connector binds it.
     */
    @Override
    public void setQueryColumnValue(PreparedStatement statement, Column column, int pos, Object value) throws SQLException {
        if (value instanceof String) {
            statement.setObject(pos, value, Types.OTHER);
        }
        else {
            super.setQueryColumnValue(statement, column, pos, value);
        }
    }

    /**
     * Validates that the rangefeed cluster setting is enabled, which is a prerequisite
     * for changefeed operations. Table-level privileges (CHANGEFEED, ALL, admin role)
     * are intentionally not checked here -- CockroachDB validates them when
     * CREATE CHANGEFEED runs and returns accurate, version-specific error messages.
     *
     * @throws SQLException if rangefeed is disabled
     */
    public void checkRangefeedEnabled() throws SQLException {
        Connection conn = connection();

        try (var stmt = conn.createStatement()) {
            boolean rangefeedEnabled = false;
            try {
                stmt.execute("SHOW CLUSTER SETTING kv.rangefeed.enabled");
                var rs = stmt.getResultSet();
                if (rs != null && rs.next()) {
                    String rangefeedSetting = rs.getString(1);
                    rangefeedEnabled = "true".equalsIgnoreCase(rangefeedSetting) || "t".equalsIgnoreCase(rangefeedSetting);
                }
            }
            catch (SQLException e) {
                String msg = e.getMessage();
                if (msg != null && (msg.contains("VIEWCLUSTERSETTING") || msg.contains("MODIFYCLUSTERSETTING"))) {
                    LOGGER.warn("Cannot check rangefeed cluster setting due to insufficient privileges. " +
                            "Assuming rangefeed is enabled. If changefeeds fail, ensure 'kv.rangefeed.enabled = true' " +
                            "and grant VIEWCLUSTERSETTING to user '{}': GRANT VIEWCLUSTERSETTING TO {}",
                            connectorConfig.getUser(), connectorConfig.getUser());
                    rangefeedEnabled = true;
                }
                else {
                    throw e;
                }
            }

            if (!rangefeedEnabled) {
                throw new SQLException("Rangefeed is disabled. Enable with: SET CLUSTER SETTING kv.rangefeed.enabled = true;");
            }
        }
    }

    static String buildConnectionUrl(CockroachDBConnectorConfig config) {
        StringBuilder url = new StringBuilder();
        url.append("jdbc:postgresql://");
        url.append(config.getHostname());
        url.append(":").append(config.getPort());
        url.append("/").append(config.getDatabaseName());

        CockroachDBConnectorConfig.SecureConnectionMode sslMode = parseSslMode(config);
        if (sslMode != CockroachDBConnectorConfig.SecureConnectionMode.DISABLED) {
            url.append("?sslmode=").append(sslMode.getValue());
        }
        return url.toString();
    }

    static Properties buildConnectionProperties(CockroachDBConnectorConfig config) {
        Properties props = new Properties();

        String user = config.getUser();
        if (user != null) {
            props.setProperty("user", user);
        }
        String password = config.getPassword();
        if (password != null) {
            props.setProperty("password", password);
        }

        props.setProperty("connectTimeout", String.valueOf(config.getConnectionTimeoutMs() / 1000));

        CockroachDBConnectorConfig.SecureConnectionMode sslMode = parseSslMode(config);
        if (sslMode != CockroachDBConnectorConfig.SecureConnectionMode.DISABLED) {
            if (config.getSslRootCert() != null) {
                props.setProperty("sslrootcert", config.getSslRootCert());
            }
            if (config.getSslClientCert() != null) {
                props.setProperty("sslcert", config.getSslClientCert());
            }
            if (config.getSslClientKey() != null) {
                props.setProperty("sslkey", config.getSslClientKey());
            }
            if (config.getSslClientKeyPassword() != null) {
                props.setProperty("sslpassword", config.getSslClientKeyPassword());
            }
        }

        if (config.isTcpKeepAlive()) {
            props.setProperty("tcpKeepAlive", "true");
        }

        return props;
    }

    /**
     * Reads the current cluster timestamp on a connection. A statement that runs on the same connection
     * afterwards has a later timestamp. The connector creates a changefeed with the timestamp as its cursor:
     * CockroachDB rejects a cursor that is ahead of the node that runs the statement by more than its clock
     * offset tolerance, which a timestamp taken from the same session never is. And a table definition that
     * is read afterwards is no older than the timestamp.
     * <p>CockroachDB evaluates {@code cluster_logical_timestamp()} only in a SERIALIZABLE transaction,
     * and the session can default to READ COMMITTED, so the query runs in a transaction of its own. The
     * transaction is ended afterwards, so that the next statement does not run in it.
     */
    public static String clusterTimestamp(Connection connection) throws SQLException {
        // Without auto-commit the driver opens the transaction itself with the next statement.
        final boolean autoCommit = connection.getAutoCommit();
        try (Statement stmt = connection.createStatement()) {
            stmt.execute(autoCommit ? "BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE" : "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE");
            String timestamp = null;
            SQLException failure = null;
            try (ResultSet rs = stmt.executeQuery(CLUSTER_TIMESTAMP_QUERY)) {
                if (rs.next()) {
                    timestamp = rs.getString(1);
                }
            }
            catch (SQLException e) {
                failure = e;
            }
            try {
                if (autoCommit) {
                    stmt.execute("ROLLBACK");
                }
                else {
                    connection.rollback();
                }
            }
            catch (SQLException e) {
                if (failure == null) {
                    throw e;
                }
                failure.addSuppressed(e);
            }
            if (failure != null) {
                throw failure;
            }
            if (timestamp == null) {
                throw new SQLException("CockroachDB returned no cluster timestamp");
            }
            return timestamp;
        }
    }

    /**
     * Opens a connection for the validation of a configuration: one attempt, without the statements of
     * {@code database.initial.statements}, and with a limit on every step. A node that accepts connections
     * while its cluster is not available never answers, and a thread that waited for it without a limit
     * would stay behind after every validation.
     *
     * @param timeout the time that the validation waits for the connection check
     */
    public static Connection connectOnce(CockroachDBConnectorConfig config, Duration timeout) throws SQLException {
        return DriverManager.getConnection(buildConnectionUrl(config), buildValidationProperties(config, timeout));
    }

    static Properties buildValidationProperties(CockroachDBConnectorConfig config, Duration timeout) {
        final Properties props = buildConnectionProperties(config);
        // One second more than the validation waits: the validation reports its own timeout, and the attempt
        // ends right after it.
        final long limit = (timeout.toMillis() + 999) / 1000 + 1;
        final long connect = config.getConnectionTimeoutMs() / 1000;
        props.setProperty("connectTimeout", String.valueOf(connect > 0 ? Math.min(connect, limit) : limit));
        props.setProperty("socketTimeout", String.valueOf(limit));
        return props;
    }

    /**
     * Reads the table definitions as {@link JdbcConnection#readSchema} does. Every read of a table schema goes
     * through this method: the start of a task, the read after a schema change, and an incremental snapshot.
     * When the read fails because CockroachDB does not accept the operator that the PostgreSQL JDBC driver uses
     * for a lookup by name, the error says so.
     */
    @Override
    public void readSchema(Tables tables, String catalogName, String schemaName, TableFilter tableFilter,
                           ColumnNameFilter columnFilter, boolean removeTablesNotFoundInJdbc)
            throws SQLException {
        try {
            super.readSchema(tables, catalogName, schemaName, tableFilter, columnFilter, removeTablesNotFoundInJdbc);
        }
        catch (SQLException e) {
            throw withNameLookupHint(e);
        }
    }

    /**
     * Reads the names of the virtual computed columns of a table. CockroachDB computes such a column when it
     * reads a row and does not store it, and a changefeed does not emit it.
     */
    public Set<String> readVirtualColumns(TableId tableId) throws SQLException {
        return prepareQueryAndMap(VIRTUAL_COLUMNS_QUERY, statement -> {
            statement.setString(1, tableId.schema());
            statement.setString(2, tableId.table());
        }, CockroachDBConnection::names);
    }

    /**
     * Reads the name of the shard column of a hash-sharded primary key. CockroachDB computes the column from
     * the columns of the declared primary key, so that key identifies a row without it. The other columns that
     * CockroachDB adds to a primary index are no function of the declared primary key: a row of a
     * {@code REGIONAL BY ROW} table can move to another region.
     *
     * @return the name of the shard column, or no name for a primary key that is not hash-sharded
     */
    public Set<String> readShardColumnOfPrimaryKey(TableId tableId) throws SQLException {
        return prepareQueryAndMap(SHARD_COLUMN_OF_PRIMARY_KEY_QUERY, statement -> {
            statement.setString(1, tableId.schema());
            statement.setString(2, tableId.table());
        }, CockroachDBConnection::names);
    }

    /**
     * Reads the names of the virtual computed columns of every table of the database.
     *
     * @return the names by table; the table ids have the schema and the table name and no catalog
     */
    public Map<TableId, Set<String>> readVirtualColumns() throws SQLException {
        return queryAndMap(ALL_VIRTUAL_COLUMNS_QUERY, rs -> {
            final Map<TableId, Set<String>> columns = new HashMap<>();
            while (rs.next()) {
                columns.computeIfAbsent(new TableId(null, rs.getString(1), rs.getString(2)), tableId -> new LinkedHashSet<>()).add(rs.getString(3));
            }
            return columns;
        });
    }

    /**
     * Reads the name of the shard column of every hash-sharded primary key of the database.
     *
     * @return the name by table, for the tables with such a key; the table ids have the schema and the table
     *         name and no catalog
     */
    public Map<TableId, String> readShardColumnsOfPrimaryKeys() throws SQLException {
        return queryAndMap(ALL_SHARD_COLUMNS_OF_PRIMARY_KEYS_QUERY, rs -> {
            final Map<TableId, String> columns = new HashMap<>();
            while (rs.next()) {
                columns.put(new TableId(null, rs.getString(1), rs.getString(2)), rs.getString(3));
            }
            return columns;
        });
    }

    /**
     * Reads the names of the columns that a table has now. They can be fewer than the columns of the table
     * definition that the connector has: the connector reads a definition again when an event differs from it,
     * and a table can lose a column without an event.
     *
     * @return the names, or no name for a table that does not exist
     */
    public Set<String> readColumnNames(TableId tableId) throws SQLException {
        return prepareQueryAndMap(COLUMNS_QUERY, statement -> {
            statement.setString(1, tableId.schema());
            statement.setString(2, tableId.table());
        }, CockroachDBConnection::names);
    }

    private static Set<String> names(ResultSet rs) throws SQLException {
        final Set<String> names = new LinkedHashSet<>();
        while (rs.next()) {
            names.add(rs.getString(1));
        }
        return names;
    }

    /**
     * The chunk queries of an incremental snapshot name the columns that they read. See
     * {@link CockroachDBChunkQueryBuilder}.
     */
    @Override
    public <T extends DataCollectionId> ChunkQueryBuilder<T> chunkQueryBuilder(RelationalDatabaseConnectorConfig connectorConfig) {
        return new CockroachDBChunkQueryBuilder<>(connectorConfig, this);
    }

    /**
     * Says why a lookup of a table or its columns failed when CockroachDB does not accept the operator that the
     * PostgreSQL JDBC driver writes into its catalog queries for a name. The driver does that since version
     * 42.7.15, and CockroachDB releases that do not know the operator answer with a syntax error. The
     * explanation comes first, because the error of CockroachDB quotes the whole catalog query. Every other
     * error comes back as it is.
     */
    static SQLException withNameLookupHint(SQLException failure) {
        final String message = failure.getMessage();
        if (!SYNTAX_ERROR.equals(failure.getSQLState()) || message == null || !message.contains(NAME_OPERATOR_ERROR_TEXT)) {
            return failure;
        }
        return new SQLException(NAME_LOOKUP_HINT + message, failure.getSQLState(), failure);
    }

    private static CockroachDBConnectorConfig.SecureConnectionMode parseSslMode(CockroachDBConnectorConfig config) {
        CockroachDBConnectorConfig.SecureConnectionMode mode = CockroachDBConnectorConfig.SecureConnectionMode.parse(config.getSslMode());
        return mode != null ? mode : CockroachDBConnectorConfig.SecureConnectionMode.PREFER;
    }

    private static String validateIdentifier(String identifier) throws SQLException {
        if (identifier == null || identifier.trim().isEmpty()) {
            throw new SQLException("Schema/table identifier must not be null or empty");
        }
        if (identifier.contains("\"") || identifier.contains("\0")) {
            throw new SQLException("Schema/table identifier '" + identifier
                    + "' contains disallowed characters (double-quote or null byte).");
        }
        if (!identifier.matches("[a-zA-Z0-9_]+")) {
            return "\"" + identifier + "\"";
        }
        return identifier;
    }

    /**
     * Classifies a connect-time failure as transient (retried up to
     * {@code connection.max.retries} times) or permanent.
     *
     * <p>The whole SQL state class 08 (connection exception) is transient by prefix:
     * pgjdbc raises 08001 for both connection-refused and unknown-host failures, so
     * enumerating individual members misses the most common transient connect error
     * (debezium/dbz#2285). 57P01 (admin_shutdown) is raised while a node drains during a
     * rolling restart. 40001, 40P01, and 40003 are CockroachDB's retryable transaction
     * states; 40003 (statement_completion_unknown) is safe to retry here because nothing
     * is in flight at connection establishment.</p>
     */
    static boolean isTransientError(SQLException e) {
        String sqlState = e.getSQLState();
        if (sqlState == null) {
            return false;
        }
        return SERIALIZATION_FAILURE.equals(sqlState)
                || STATEMENT_COMPLETION_UNKNOWN.equals(sqlState)
                || DEADLOCK_DETECTED.equals(sqlState)
                || ADMIN_SHUTDOWN.equals(sqlState)
                || sqlState.startsWith(CONNECTION_EXCEPTION_CLASS_PREFIX);
    }

    /**
     * The columns of a result, which of them have the form of a changefeed event, and the size of a row: the
     * greatest position of a column of the result or of the table.
     */
    private static final class ResultForm {

        private final ColumnUtils.ColumnArray columnArray;
        private final boolean[] changefeedValue;
        private final int rowSize;

        private ResultForm(ColumnUtils.ColumnArray columnArray, boolean[] changefeedValue, int rowSize) {
            this.columnArray = columnArray;
            this.changefeedValue = changefeedValue;
            this.rowSize = rowSize;
        }
    }
}
