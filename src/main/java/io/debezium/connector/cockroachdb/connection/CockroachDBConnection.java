/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb.connection;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Optional;
import java.util.Properties;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.cockroachdb.CockroachDBConnectorConfig;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.Tables;
import io.debezium.relational.Tables.ColumnNameFilter;
import io.debezium.relational.Tables.TableFilter;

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
    private static final String CONNECTION_EXCEPTION_CLASS_PREFIX = "08";
    private static final String SYNTAX_ERROR = "42601";

    /**
     * How CockroachDB reports the operator {@code OPERATOR(pg_catalog.~~)} when its parser does not know it.
     */
    private static final String NAME_OPERATOR_ERROR_TEXT = "at or near \"~\": syntax error";

    private static final String NAME_LOOKUP_HINT = "This CockroachDB version does not accept the operator OPERATOR(pg_catalog.~~), "
            + "which the PostgreSQL JDBC driver uses to look up tables and columns by name. "
            + "Upgrade CockroachDB to a release that accepts the operator. CockroachDB reports: ";

    private final CockroachDBConnectorConfig connectorConfig;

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
        super(config.getJdbcConfig(), createConnectionFactory(config), "\"", "\"");
        this.connectorConfig = config;
    }

    @Override
    public Optional<Boolean> nullsSortLast() {
        // CockroachDB (PostgreSQL-compatible): NULLs sort last in ASC order
        return Optional.of(true);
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
}
