/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb.connection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.connect.data.Schema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.cockroachdb.CockroachDBChangeRecordEmitter;
import io.debezium.connector.cockroachdb.CockroachDBConnectorConfig;
import io.debezium.connector.cockroachdb.CockroachDBValueConverterProvider;
import io.debezium.connector.cockroachdb.SnapshotKeyValue;
import io.debezium.connector.cockroachdb.serialization.ChangefeedJsonMapper;
import io.debezium.data.ValueWrapper;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.source.snapshot.incremental.ChunkQueryBuilder;
import io.debezium.pipeline.source.snapshot.incremental.IncrementalSnapshotContext;
import io.debezium.pipeline.source.snapshot.incremental.SignalBasedIncrementalSnapshotContext;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.util.ColumnUtils;

/**
 * Tests for CockroachDB connection handling.
 *
 * @author Virag Tripathi
 */
public class CockroachDBConnectionTest {

    private static final String CHUNK_QUERY_SESSION = "SET TIME ZONE 'UTC'; SET intervalstyle = 'postgres'; SET null_ordered_last = false; "
            + "SET extra_float_digits = 3; SET bytea_output = 'hex'";

    private CockroachDBConnection connection;
    private CockroachDBConnectorConfig config;

    @BeforeEach
    public void setUp() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "26257");
        props.put("database.user", "root");
        props.put("database.password", "");
        props.put("database.dbname", "testdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");

        config = new CockroachDBConnectorConfig(Configuration.from(props));
        connection = new CockroachDBConnection(config);
    }

    @Test
    public void shouldCreateConnection() {
        // This test would require a real database connection
        // For now, we'll test the configuration
        assertThat(connection).isNotNull();
        assertThat(config.getHostname()).isEqualTo("localhost");
        assertThat(config.getPort()).isEqualTo(26257);
        assertThat(config.getUser()).isEqualTo("root");
        assertThat(config.getDatabaseName()).isEqualTo("testdb");
    }

    @Test
    public void shouldHandleConnectionFailure() {
        // Test with invalid connection parameters
        Map<String, String> invalidProps = new HashMap<>();
        invalidProps.put("database.hostname", "invalid-host");
        invalidProps.put("database.port", "26257");
        invalidProps.put("database.user", "root");
        invalidProps.put("database.password", "");
        invalidProps.put("database.dbname", "testdb");
        invalidProps.put("database.server.name", "test-server");
        invalidProps.put("topic.prefix", "test");

        CockroachDBConnectorConfig invalidConfig = new CockroachDBConnectorConfig(Configuration.from(invalidProps));
        CockroachDBConnection invalidConnection = new CockroachDBConnection(invalidConfig);

        // The connection should be created but may fail when actually connecting
        assertThat(invalidConnection).isNotNull();
    }

    @Test
    public void shouldHandleNullPassword() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "26257");
        props.put("database.user", "root");
        props.put("database.password", null);
        props.put("database.dbname", "testdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");

        CockroachDBConnectorConfig configWithNullPassword = new CockroachDBConnectorConfig(Configuration.from(props));
        CockroachDBConnection connectionWithNullPassword = new CockroachDBConnection(configWithNullPassword);

        assertThat(connectionWithNullPassword).isNotNull();
    }

    @Test
    public void shouldHandleEmptyPassword() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "26257");
        props.put("database.user", "root");
        props.put("database.password", "");
        props.put("database.dbname", "testdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");

        CockroachDBConnectorConfig configWithEmptyPassword = new CockroachDBConnectorConfig(Configuration.from(props));
        CockroachDBConnection connectionWithEmptyPassword = new CockroachDBConnection(configWithEmptyPassword);

        assertThat(connectionWithEmptyPassword).isNotNull();
    }

    @Test
    public void shouldHandleSSLConfiguration() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "26257");
        props.put("database.user", "root");
        props.put("database.password", "");
        props.put("database.dbname", "testdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");
        props.put("database.sslmode", "require");

        CockroachDBConnectorConfig sslConfig = new CockroachDBConnectorConfig(Configuration.from(props));
        CockroachDBConnection sslConnection = new CockroachDBConnection(sslConfig);

        assertThat(sslConnection).isNotNull();
        assertThat(sslConfig.getSslMode()).isEqualTo("require");
    }

    @Test
    public void shouldHandleConnectionTimeout() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "26257");
        props.put("database.user", "root");
        props.put("database.password", "");
        props.put("database.dbname", "testdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");
        props.put("connection.timeout.ms", "5000");

        CockroachDBConnectorConfig timeoutConfig = new CockroachDBConnectorConfig(Configuration.from(props));
        CockroachDBConnection timeoutConnection = new CockroachDBConnection(timeoutConfig);

        assertThat(timeoutConnection).isNotNull();
        assertThat(timeoutConfig.getConnectionTimeoutMs()).isEqualTo(5000L);
    }

    @Test
    public void shouldHandleOnConnectStatements() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "26257");
        props.put("database.user", "root");
        props.put("database.password", "");
        props.put("database.dbname", "testdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");
        props.put("database.initial.statements", "SET timezone='UTC'; SET application_name='debezium'");

        CockroachDBConnectorConfig onConnectConfig = new CockroachDBConnectorConfig(Configuration.from(props));
        CockroachDBConnection onConnectConnection = new CockroachDBConnection(onConnectConfig);

        assertThat(onConnectConnection).isNotNull();
        assertThat(onConnectConfig.getOnConnectStatements())
                .isEqualTo("SET timezone='UTC'; SET application_name='debezium'");
    }

    @Test
    public void shouldHandleReadOnlyConnection() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "26257");
        props.put("database.user", "root");
        props.put("database.password", "");
        props.put("database.dbname", "testdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");
        props.put("read.only", "true");

        CockroachDBConnectorConfig readOnlyConfig = new CockroachDBConnectorConfig(Configuration.from(props));
        CockroachDBConnection readOnlyConnection = new CockroachDBConnection(readOnlyConfig);

        assertThat(readOnlyConnection).isNotNull();
        assertThat(readOnlyConfig.isReadOnlyConnection()).isTrue();
    }

    @Test
    public void shouldHandleTCPKeepAlive() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "26257");
        props.put("database.user", "root");
        props.put("database.password", "");
        props.put("database.dbname", "testdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");
        props.put("database.tcpKeepAlive", "true");

        CockroachDBConnectorConfig tcpKeepAliveConfig = new CockroachDBConnectorConfig(Configuration.from(props));
        CockroachDBConnection tcpKeepAliveConnection = new CockroachDBConnection(tcpKeepAliveConfig);

        assertThat(tcpKeepAliveConnection).isNotNull();
        assertThat(tcpKeepAliveConfig.isTcpKeepAlive()).isTrue();
    }

    @Test
    public void shouldClassifyRetryableTransactionStatesAsTransient() {
        // 40001 serialization_failure, 40P01 deadlock_detected, 40003 statement_completion_unknown
        // (ambiguous result; safe to retry at connection establishment where nothing is in flight).
        assertThat(CockroachDBConnection.isTransientError(new SQLException("retry", "40001"))).isTrue();
        assertThat(CockroachDBConnection.isTransientError(new SQLException("deadlock", "40P01"))).isTrue();
        assertThat(CockroachDBConnection.isTransientError(new SQLException("ambiguous", "40003"))).isTrue();
    }

    @Test
    public void shouldClassifyWholeConnectionExceptionClassAsTransient() {
        // pgjdbc raises 08001 for both connection-refused and unknown-host (debezium/dbz#2285),
        // so the whole 08 class must be transient, not an enumerated subset.
        for (String state : new String[]{ "08000", "08001", "08003", "08004", "08006", "08007", "08P01", "08S01" }) {
            assertThat(CockroachDBConnection.isTransientError(new SQLException("conn", state)))
                    .as("SQL state %s", state)
                    .isTrue();
        }
    }

    @Test
    public void shouldClassifyNodeShutdownAsTransient() {
        // 57P01 admin_shutdown is raised while a CockroachDB node drains during a rolling restart.
        assertThat(CockroachDBConnection.isTransientError(new SQLException("draining", "57P01"))).isTrue();
    }

    @Test
    public void shouldNotClassifyNonTransientStatesAsTransient() {
        assertThat(CockroachDBConnection.isTransientError(new SQLException("syntax", "42601"))).isFalse();
        assertThat(CockroachDBConnection.isTransientError(new SQLException("auth", "28P01"))).isFalse();
        assertThat(CockroachDBConnection.isTransientError(new SQLException("no state", (String) null))).isFalse();
    }

    private CockroachDBConnectorConfig configWith(Map<String, String> extra) {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "db.example.com");
        props.put("database.port", "26257");
        props.put("database.user", "cdc_user");
        props.put("database.password", "secret");
        props.put("database.dbname", "appdb");
        props.put("topic.prefix", "crdb");
        props.putAll(extra);
        return new CockroachDBConnectorConfig(Configuration.from(props));
    }

    @Test
    public void shouldBuildPlainUrlWhenSslDisabled() {
        CockroachDBConnectorConfig config = configWith(Map.of("database.sslmode", "disable"));
        assertThat(CockroachDBConnection.buildConnectionUrl(config))
                .isEqualTo("jdbc:postgresql://db.example.com:26257/appdb");
    }

    @Test
    public void shouldAppendSslModeToUrlForSecureModes() {
        assertThat(CockroachDBConnection.buildConnectionUrl(configWith(Map.of("database.sslmode", "require"))))
                .isEqualTo("jdbc:postgresql://db.example.com:26257/appdb?sslmode=require");
        assertThat(CockroachDBConnection.buildConnectionUrl(configWith(Map.of("database.sslmode", "verify-full"))))
                .isEqualTo("jdbc:postgresql://db.example.com:26257/appdb?sslmode=verify-full");
    }

    @Test
    public void shouldBuildCredentialAndTimeoutProperties() {
        CockroachDBConnectorConfig config = configWith(Map.of(
                "database.sslmode", "disable",
                "connection.timeout.ms", "30000"));
        Properties props = CockroachDBConnection.buildConnectionProperties(config);
        assertThat(props.getProperty("user")).isEqualTo("cdc_user");
        assertThat(props.getProperty("password")).isEqualTo("secret");
        assertThat(props.getProperty("connectTimeout")).as("milliseconds convert to seconds").isEqualTo("30");
        assertThat(props.getProperty("tcpKeepAlive")).as("keepalive defaults on").isEqualTo("true");
    }

    @Test
    public void shouldLimitEveryStepOfAConnectionForAValidation() {
        // One second more than the validation waits, and never more than the configured connection timeout.
        Properties props = CockroachDBConnection.buildValidationProperties(config, Duration.ofMillis(4500));

        assertThat(props.getProperty("socketTimeout")).isEqualTo("6");
        assertThat(props.getProperty("connectTimeout")).isEqualTo("6");
        assertThat(props.getProperty("user")).isEqualTo("root");

        Map<String, String> shortConnectTimeout = new HashMap<>(config.getConfig().asMap());
        shortConnectTimeout.put(CockroachDBConnectorConfig.CONNECTION_TIMEOUT_MS.name(), "2000");
        props = CockroachDBConnection.buildValidationProperties(
                new CockroachDBConnectorConfig(Configuration.from(shortConnectTimeout)), Duration.ofMillis(4500));

        assertThat(props.getProperty("socketTimeout")).isEqualTo("6");
        assertThat(props.getProperty("connectTimeout")).isEqualTo("2");
    }

    @Test
    public void shouldMapTlsFilesOnlyForSecureModes() {
        Map<String, String> tls = Map.of(
                "database.sslmode", "verify-full",
                "database.sslrootcert", "/certs/ca.crt",
                "database.sslcert", "/certs/client.crt",
                "database.sslkey", "/certs/client.key",
                "database.sslpassword", "keypass");
        Properties secure = CockroachDBConnection.buildConnectionProperties(configWith(tls));
        assertThat(secure.getProperty("sslrootcert")).isEqualTo("/certs/ca.crt");
        assertThat(secure.getProperty("sslcert")).isEqualTo("/certs/client.crt");
        assertThat(secure.getProperty("sslkey")).isEqualTo("/certs/client.key");
        assertThat(secure.getProperty("sslpassword")).isEqualTo("keypass");

        Map<String, String> disabled = new HashMap<>(tls);
        disabled.put("database.sslmode", "disable");
        Properties plain = CockroachDBConnection.buildConnectionProperties(configWith(disabled));
        assertThat(plain.getProperty("sslrootcert")).as("TLS files are ignored when SSL is disabled").isNull();
        assertThat(plain.getProperty("sslcert")).isNull();
    }

    @Test
    public void shouldOmitKeepAliveWhenDisabled() {
        CockroachDBConnectorConfig config = configWith(Map.of(
                "database.sslmode", "disable",
                "database.tcpKeepAlive", "false"));
        assertThat(CockroachDBConnection.buildConnectionProperties(config).getProperty("tcpKeepAlive")).isNull();
    }

    @Test
    public void shouldSayWhyALookupByNameFailsWhenCockroachDBRejectsTheOperatorOfTheDriver() {
        // The error as CockroachDB v25.4.21 and v26.4.1 return it for DatabaseMetaData.getColumns() of the
        // PostgreSQL JDBC driver 42.7.15 with a schema name and a table name, with the statement shortened.
        final SQLException failure = new SQLException("ERROR: at or near \"~\": syntax error\n  Detail: source SQL:\n"
                + "SELECT * FROM (SELECT current_database() AS current_database, n.nspname,c.relname,a.attname FROM pg_catalog.pg_namespace n "
                + "WHERE a.attnum > 0 AND NOT a.attisdropped  AND n.nspname OPERATOR(pg_catalog.~~) $1 AND c.relname OPERATOR(pg_catalog.~~) $2) c "
                + "WHERE true  ORDER BY nspname,c.relname,attnum \n  Hint: try \\h <SOURCE>", "42601");

        final SQLException explained = CockroachDBConnection.withNameLookupHint(failure);

        assertThat(explained.getMessage())
                .startsWith("This CockroachDB version does not accept the operator OPERATOR(pg_catalog.~~)")
                .contains("Upgrade CockroachDB")
                .contains("ERROR: at or near \"~\": syntax error")
                .endsWith("Hint: try \\h <SOURCE>");
        assertThat(explained.getSQLState()).isEqualTo("42601");
        assertThat((Throwable) explained.getCause()).isSameAs(failure);
    }

    @Test
    public void shouldSayWhyALookupByNameFailsWhenTheDriverLeavesTheStatementOutOfTheMessage() {
        // With logServerErrorDetail=false the driver reports the first line only.
        final SQLException failure = new SQLException("ERROR: at or near \"~\": syntax error", "42601");

        assertThat(CockroachDBConnection.withNameLookupHint(failure).getMessage())
                .startsWith("This CockroachDB version does not accept the operator OPERATOR(pg_catalog.~~)")
                .contains("Upgrade CockroachDB")
                .endsWith("ERROR: at or near \"~\": syntax error");
    }

    @Test
    public void shouldLeaveOtherErrorsOfALookupAsTheyAre() {
        final SQLException otherSyntaxError = new SQLException("ERROR: at or near \"from\": syntax error", "42601");
        // CockroachDB quotes the statement in every syntax error, and the statements of the driver contain the
        // operator. Only the first line says where the error is.
        final SQLException otherSyntaxErrorInALookupByName = new SQLException("ERROR: at or near \"from\": syntax error\n  Detail: source SQL:\n"
                + "SELECT n.nspname FROM pg_catalog.pg_namespace n WHERE n.nspname OPERATOR(pg_catalog.~~) $1 AND c.relname OPERATOR(pg_catalog.~) '^pg_'",
                "42601");
        final SQLException missingTable = new SQLException("ERROR: relation \"t\" does not exist", "42P01");
        final SQLException tildeInAnotherError = new SQLException("ERROR: at or near \"~\": syntax error", "XXUUU");
        final SQLException withoutState = new SQLException("ERROR: at or near \"~\": syntax error");
        final SQLException withoutMessage = new SQLException(null, "42601");

        assertThat((Throwable) CockroachDBConnection.withNameLookupHint(otherSyntaxError)).isSameAs(otherSyntaxError);
        assertThat((Throwable) CockroachDBConnection.withNameLookupHint(otherSyntaxErrorInALookupByName)).isSameAs(otherSyntaxErrorInALookupByName);
        assertThat((Throwable) CockroachDBConnection.withNameLookupHint(missingTable)).isSameAs(missingTable);
        assertThat((Throwable) CockroachDBConnection.withNameLookupHint(tildeInAnotherError)).isSameAs(tildeInAnotherError);
        assertThat((Throwable) CockroachDBConnection.withNameLookupHint(withoutState)).isSameAs(withoutState);
        assertThat((Throwable) CockroachDBConnection.withNameLookupHint(withoutMessage)).isSameAs(withoutMessage);
    }

    @Test
    public void shouldSayWhyAReadOfTheTableSchemasFailsWhenCockroachDBRejectsTheOperatorOfTheDriver() throws SQLException {
        // Every read of a table schema goes through readSchema(): the start of a task, the read after a schema
        // change, and an incremental snapshot. For a table that the schema does not have yet, the incremental
        // snapshot of Debezium core passes the schema name, as this call does.
        final SQLException failure = new SQLException("ERROR: at or near \"~\": syntax error", "42601");
        final CockroachDBConnection lookup = connectionWhoseLookupOfTablesFailsWith(failure);

        assertThatThrownBy(() -> lookup.readSchema(new Tables(), null, "public", null, null, true))
                .isInstanceOf(SQLException.class)
                .hasMessageStartingWith("This CockroachDB version does not accept the operator OPERATOR(pg_catalog.~~)")
                .hasMessageEndingWith("ERROR: at or near \"~\": syntax error")
                .satisfies(explained -> assertThat(explained.getCause()).isSameAs(failure));
    }

    @Test
    public void shouldLeaveOtherErrorsOfAReadOfTheTableSchemasAsTheyAre() throws SQLException {
        final SQLException failure = new SQLException("ERROR: relation \"t\" does not exist", "42P01");
        final CockroachDBConnection lookup = connectionWhoseLookupOfTablesFailsWith(failure);

        assertThatThrownBy(() -> lookup.readSchema(new Tables(), null, "public", null, null, true)).isSameAs(failure);
    }

    // ---------------------------------------------------------------------------------------
    // A column that takes its value from a sequence (debezium/dbz#3258): the JDBC driver
    // reports it under the name of a serial type, and not under the name of its integer type.
    // ---------------------------------------------------------------------------------------

    @Test
    public void columnWithASequenceDefaultHasTheNameOfItsIntegerType() {
        assertThat(connection.overrideColumn(Column.editor().name("id").type("bigserial").jdbcType(Types.BIGINT)).typeName()).isEqualTo("int8");
        assertThat(connection.overrideColumn(Column.editor().name("id").type("serial").jdbcType(Types.INTEGER)).typeName()).isEqualTo("int4");
        assertThat(connection.overrideColumn(Column.editor().name("id").type("smallserial").jdbcType(Types.SMALLINT)).typeName()).isEqualTo("int2");
        assertThat(connection.overrideColumn(Column.editor().name("id").type("BIGSERIAL").jdbcType(Types.BIGINT)).typeName()).isEqualTo("int8");
    }

    @Test
    public void columnWithASequenceDefaultHasTheSchemaOfItsIntegerType() {
        final CockroachDBValueConverterProvider provider = new CockroachDBValueConverterProvider();
        final Column big = connection.overrideColumn(Column.editor().name("id").type("bigserial").jdbcType(Types.BIGINT)).create();
        final Column medium = connection.overrideColumn(Column.editor().name("id").type("serial").jdbcType(Types.INTEGER)).create();
        final Column small = connection.overrideColumn(Column.editor().name("id").type("smallserial").jdbcType(Types.SMALLINT)).create();

        assertThat(provider.schemaBuilder(big).build().type()).isEqualTo(Schema.Type.INT64);
        assertThat(provider.schemaBuilder(medium).build().type()).isEqualTo(Schema.Type.INT32);
        assertThat(provider.schemaBuilder(small).build().type()).isEqualTo(Schema.Type.INT16);
        assertThat(big.typeExpression()).isEqualTo("int8");
        assertThat(big.jdbcType()).isEqualTo(Types.BIGINT);
    }

    @Test
    public void columnOfAnotherTypeKeepsTheNameOfItsType() {
        assertThat(connection.overrideColumn(Column.editor().name("c").type("int8").jdbcType(Types.BIGINT)).typeName()).isEqualTo("int8");
        assertThat(connection.overrideColumn(Column.editor().name("c").type("text").jdbcType(Types.VARCHAR)).typeName()).isEqualTo("text");
        assertThat(connection.overrideColumn(Column.editor().name("c").type("numeric").jdbcType(Types.NUMERIC)).typeName()).isEqualTo("numeric");
        // The name of an enumerated type, which the driver reports as VARCHAR.
        assertThat(connection.overrideColumn(Column.editor().name("c").type("serial").jdbcType(Types.VARCHAR)).typeName()).isEqualTo("serial");
        assertThat(connection.overrideColumn(Column.editor().name("c").type("bigserial").jdbcType(Types.VARCHAR)).typeName()).isEqualTo("bigserial");
        assertThat(connection.overrideColumn(Column.editor().name("c").jdbcType(Types.BIGINT)).typeName()).isNull();
    }

    // ---------------------------------------------------------------------------------------
    // Rows of an incremental snapshot (debezium/dbz#3243): a chunk query returns a
    // column as JSON, which is the form of a changefeed event, and the columns that bound the
    // chunks a second time as text.
    // ---------------------------------------------------------------------------------------

    private static Table payments() {
        return Table.editor()
                .tableId(new TableId("testdb", "public", "payments"))
                .addColumn(Column.editor().name("id").type("INT8").jdbcType(Types.BIGINT).optional(false).create())
                .addColumn(Column.editor().name("paid_at").type("TIMESTAMPTZ").jdbcType(Types.TIMESTAMP_WITH_TIMEZONE).optional(true).create())
                .addColumn(Column.editor().name("amount").type("DECIMAL").jdbcType(Types.NUMERIC).optional(true).create())
                .addColumn(Column.editor().name("note").type("STRING").jdbcType(Types.VARCHAR).optional(true).create())
                .setPrimaryKeyNames("id")
                .create();
    }

    /** A result with one row. Each column has a name, the name of its type, and its value. */
    private static ResultSet resultWith(String[]... columns) throws SQLException {
        final ResultSetMetaData metaData = mock(ResultSetMetaData.class);
        final ResultSet rs = mock(ResultSet.class);
        when(rs.getMetaData()).thenReturn(metaData);
        when(metaData.getColumnCount()).thenReturn(columns.length);
        for (int i = 0; i < columns.length; i++) {
            when(metaData.getColumnName(i + 1)).thenReturn(columns[i][0]);
            when(metaData.getColumnTypeName(i + 1)).thenReturn(columns[i][1]);
            when(rs.getString(i + 1)).thenReturn(columns[i][2]);
            when(rs.getObject(i + 1)).thenReturn(columns[i][2]);
        }
        return rs;
    }

    @Test
    public void rowOfAChunkHasTheValuesOfAChangefeedEvent() throws Exception {
        final Table table = payments();
        final ResultSet rs = resultWith(
                new String[]{ "id", "jsonb", "7" },
                new String[]{ "paid_at", "jsonb", "\"2026-06-08T09:01:45.883123Z\"" },
                new String[]{ "amount", "jsonb", "1.50" },
                new String[]{ "note", "jsonb", null },
                new String[]{ "id", "text", "7" });
        final ColumnUtils.ColumnArray columnsOfResult = ColumnUtils.toArray(rs, table);

        final Object[] row = connection.rowToArray(table, rs, columnsOfResult);

        final Object[] event = CockroachDBChangeRecordEmitter.extractColumnValues(
                ChangefeedJsonMapper.create().readTree("{\"id\": 7, \"paid_at\": \"2026-06-08T09:01:45.883123Z\", \"amount\": 1.50, \"note\": null}"),
                table.columns());
        assertThat(row).hasSize(4);
        assertThat(row[0]).isInstanceOf(SnapshotKeyValue.class);
        assertThat(((SnapshotKeyValue) row[0]).changefeedValue()).isEqualTo(event[0]).isEqualTo(7L);
        assertThat(row[1]).isEqualTo(event[1]).isNotNull();
        assertThat(row[2]).isEqualTo(event[2]).isEqualTo("1.50");
        assertThat(row[3]).isNull();
        // The next row of the same result.
        assertThat(connection.rowToArray(table, rs, columnsOfResult)).usingRecursiveComparison().isEqualTo(row);
    }

    @Test
    public void columnThatBoundsTheChunksHasItsTextForTheNextChunkQuery() throws Exception {
        final Table table = payments();
        final ResultSet rs = resultWith(
                new String[]{ "id", "jsonb", "7" },
                new String[]{ "paid_at", "jsonb", "\"2026-06-08T09:01:45.883123Z\"" },
                new String[]{ "id", "text", "7" });

        final Object[] row = connection.rowToArray(table, rs, ColumnUtils.toArray(rs, table));

        // The incremental snapshot takes the bound of the next chunk from the wrapped value.
        assertThat(row[0]).isInstanceOf(ValueWrapper.class);
        assertThat(((ValueWrapper<?>) row[0]).getWrappedValue()).isEqualTo("7");
        assertThat(row[1]).isNotNull().isNotInstanceOf(ValueWrapper.class);
    }

    @Test
    public void columnThatBoundsTheChunksAndIsNullStaysNull() throws Exception {
        final Table table = payments();
        final ResultSet rs = resultWith(
                new String[]{ "id", "jsonb", "7" },
                new String[]{ "note", "jsonb", null },
                new String[]{ "note", "text", null });

        final Object[] row = connection.rowToArray(table, rs, ColumnUtils.toArray(rs, table));

        assertThat(row[0]).isEqualTo(7L);
        assertThat(row[3]).isNull();
    }

    @Test
    public void rowOfTheMaximumKeyQueryHasTheBoundsAsText() throws Exception {
        final Table table = payments();
        final ResultSet rs = resultWith(new String[]{ "id", "text", "9000" });

        final Object[] row = connection.rowToArray(table, rs, ColumnUtils.toArray(rs, table));

        // The row has a place for every column of the table.
        assertThat(row).containsExactly("9000", null, null, null);
    }

    @Test
    public void rowsOfTheNextResultAreReadByTheColumnsOfThatResult() throws Exception {
        final Table table = payments();
        final ResultSet chunk = resultWith(new String[]{ "id", "jsonb", "7" }, new String[]{ "id", "text", "7" });
        final ResultSet maximum = resultWith(new String[]{ "id", "text", "9000" });

        assertThat(connection.rowToArray(table, chunk, ColumnUtils.toArray(chunk, table))[0]).isInstanceOf(SnapshotKeyValue.class);
        assertThat(connection.rowToArray(table, maximum, ColumnUtils.toArray(maximum, table))[0]).isEqualTo("9000");
        assertThat(connection.rowToArray(table, chunk, ColumnUtils.toArray(chunk, table))[0]).isInstanceOf(SnapshotKeyValue.class);
    }

    @Test
    public void valueThatIsNotJsonFailsTheRead() throws Exception {
        final Table table = payments();
        final ResultSet rs = resultWith(new String[]{ "id", "jsonb", "{not json" });

        assertThatThrownBy(() -> connection.rowToArray(table, rs, ColumnUtils.toArray(rs, table)))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("column 'id'")
                .hasMessageContaining("testdb.public.payments");
    }

    @Test
    public void textOfABoundIsBoundWithoutAType() throws Exception {
        // As a string it would be a VARCHAR, which CockroachDB does not compare with an enumerated type.
        final PreparedStatement statement = mock(PreparedStatement.class);
        final Column region = Column.editor().name("crdb_region").type("crdb_internal_region").jdbcType(Types.VARCHAR).create();

        connection.setQueryColumnValue(statement, region, 3, "us-east1");

        verify(statement).setObject(3, "us-east1", Types.OTHER);
        verifyNoMoreInteractions(statement);
    }

    @Test
    public void boundThatIsNotTextIsBoundAsEveryConnectorBindsIt() throws Exception {
        final PreparedStatement statement = mock(PreparedStatement.class);
        final Column id = payments().columnWithName("id");

        connection.setQueryColumnValue(statement, id, 1, 42L);

        verify(statement).setObject(1, 42L);
        verifyNoMoreInteractions(statement);
    }

    @Test
    public void chunkQueriesRunInTheSessionOfAChangefeedValue() throws Exception {
        // The statements of database.initial.statements run first, so that they cannot change the settings.
        final List<List<String>> sessions = new ArrayList<>();
        final CockroachDBConnection chunkQueries = new CockroachDBConnection(configWithInitialStatements(),
                connectionsThatRecord(sessions, new ArrayList<>(), new ArrayList<>()), true);

        chunkQueries.connection();
        chunkQueries.connection();

        assertThat(sessions).containsExactly(List.of("SET TIME ZONE 'Asia/Kolkata'", "SET bytea_output = 'base64'", CHUNK_QUERY_SESSION));
    }

    @Test
    public void connectionThatReplacesALostOneRunsChunkQueriesInTheSameSession() throws Exception {
        final List<List<String>> sessions = new ArrayList<>();
        final List<Connection> connections = new ArrayList<>();
        final CockroachDBConnection chunkQueries = new CockroachDBConnection(configWithInitialStatements(),
                connectionsThatRecord(sessions, connections, new ArrayList<>()), true);
        chunkQueries.connection();

        // The driver closes a connection that failed.
        when(connections.get(0).isClosed()).thenReturn(true);

        assertThat(chunkQueries.connection()).isSameAs(connections.get(1));
        assertThat(sessions).hasSize(2);
        assertThat(sessions.get(1)).containsExactly("SET TIME ZONE 'Asia/Kolkata'", "SET bytea_output = 'base64'", CHUNK_QUERY_SESSION);
    }

    @Test
    public void connectionForOtherQueriesKeepsTheSessionOfTheInitialStatements() throws Exception {
        final List<List<String>> sessions = new ArrayList<>();
        final CockroachDBConnection other = new CockroachDBConnection(configWithInitialStatements(),
                connectionsThatRecord(sessions, new ArrayList<>(), new ArrayList<>()), false);

        other.connection();

        assertThat(sessions).containsExactly(List.of("SET TIME ZONE 'Asia/Kolkata'", "SET bytea_output = 'base64'"));
    }

    @Test
    public void connectionThatCannotSetTheSessionOfChunkQueriesIsNotUsed() throws Exception {
        final List<List<String>> sessions = new ArrayList<>();
        final List<Connection> connections = new ArrayList<>();
        final JdbcConnection.ConnectionFactory recording = connectionsThatRecord(sessions, connections, new ArrayList<>());
        final SQLException failure = new SQLException("unrecognized configuration parameter", "42704");
        final CockroachDBConnection chunkQueries = new CockroachDBConnection(configWithInitialStatements(), jdbcConfig -> {
            final Connection jdbcConnection = recording.connect(jdbcConfig);
            if (connections.size() == 1) {
                final Statement failing = mock(Statement.class);
                when(failing.execute(CHUNK_QUERY_SESSION)).thenThrow(failure);
                when(jdbcConnection.createStatement()).thenReturn(failing);
            }
            return jdbcConnection;
        }, true);

        assertThatThrownBy(chunkQueries::connection).isSameAs(failure);

        // Without the settings a chunk query returns other values, so the next query gets a new connection.
        verify(connections.get(0)).close();
        assertThat(chunkQueries.connection()).isSameAs(connections.get(1));
        assertThat(sessions.get(1)).containsExactly("SET TIME ZONE 'Asia/Kolkata'", "SET bytea_output = 'base64'", CHUNK_QUERY_SESSION);
    }

    @Test
    public void statementOfALostConnectionIsPreparedAgain() throws Exception {
        // The incremental snapshot writes its window signals with a statement that the connection keeps prepared.
        final List<Connection> connections = new ArrayList<>();
        final List<PreparedStatement> prepared = new ArrayList<>();
        final CockroachDBConnection snapshot = new CockroachDBConnection(config, connectionsThatRecord(new ArrayList<>(), connections, prepared), false);
        final String insert = "INSERT INTO \"signals\" VALUES (?, ?, ?)";
        snapshot.prepareUpdate(insert, null);
        snapshot.prepareUpdate(insert, null);
        assertThat(prepared).hasSize(1);
        verify(prepared.get(0), times(2)).execute();

        // The driver closes a connection that failed, and a statement of that connection fails from then on.
        when(connections.get(0).isClosed()).thenReturn(true);
        when(prepared.get(0).execute()).thenThrow(new SQLException("This connection has been closed.", "08003"));

        snapshot.prepareUpdate(insert, null);

        assertThat(connections).hasSize(2);
        assertThat(prepared).hasSize(2);
        verify(prepared.get(1)).execute();
        verify(connections.get(1)).prepareStatement(insert);
    }

    @Test
    public void snapshotQueryThatLosesItsConnectionRunsAgain() throws Exception {
        final CockroachDBConnection snapshot = new CockroachDBConnection(configThatRetriesAtOnce(),
                connectionsThatRecord(new ArrayList<>(), new ArrayList<>(), new ArrayList<>()), true);
        final AtomicInteger attempts = new AtomicInteger();

        final String rows = snapshot.withRetries(() -> {
            if (attempts.incrementAndGet() == 1) {
                throw new SQLException("An I/O error occurred while sending to the backend.", "08006");
            }
            return "rows";
        });

        assertThat(rows).isEqualTo("rows");
        assertThat(attempts).hasValue(2);
    }

    @Test
    public void snapshotQueryRunsAgainWhenCockroachDBAsksTheClientToRetry() throws Exception {
        final CockroachDBConnection snapshot = new CockroachDBConnection(configThatRetriesAtOnce(),
                connectionsThatRecord(new ArrayList<>(), new ArrayList<>(), new ArrayList<>()), true);
        final AtomicInteger attempts = new AtomicInteger();

        final String rows = snapshot.withRetries(() -> {
            if (attempts.incrementAndGet() < 3) {
                throw new SQLException("restart transaction: TransactionRetryWithProtoRefreshError: ReadWithinUncertaintyIntervalError", "40001");
            }
            return "rows";
        });

        assertThat(rows).isEqualTo("rows");
        assertThat(attempts).hasValue(3);
    }

    @Test
    public void snapshotQueryThatFailsForAnotherReasonDoesNotRunAgain() throws Exception {
        final CockroachDBConnection snapshot = new CockroachDBConnection(configThatRetriesAtOnce(),
                connectionsThatRecord(new ArrayList<>(), new ArrayList<>(), new ArrayList<>()), true);
        final AtomicInteger attempts = new AtomicInteger();
        final SQLException failure = new SQLException("column \"note\" does not exist", "42703");

        assertThatThrownBy(() -> snapshot.withRetries(() -> {
            attempts.incrementAndGet();
            throw failure;
        })).isSameAs(failure);

        assertThat(attempts).hasValue(1);
    }

    @Test
    public void snapshotQueryGivesUpAfterTheRetriesOfAConnection() throws Exception {
        // connection.max.retries has the default of three.
        final CockroachDBConnection snapshot = new CockroachDBConnection(configThatRetriesAtOnce(),
                connectionsThatRecord(new ArrayList<>(), new ArrayList<>(), new ArrayList<>()), true);
        final List<SQLException> failures = new ArrayList<>();

        assertThatThrownBy(() -> snapshot.withRetries(() -> {
            failures.add(new SQLException("server is shutting down", "57P01"));
            throw failures.get(failures.size() - 1);
        })).isSameAs(failures.get(3));

        assertThat(failures).hasSize(4);
    }

    @Test
    public void snapshotQueryThatIsCanceledWithItsSessionRunsAgainOnANewConnection() throws Exception {
        // CockroachDB can answer the query of a session that it closes, after CANCEL SESSION or while the node
        // drains, with "query execution canceled" before the connection ends. The driver reports that error
        // and closes the connection (debezium/dbz#3272).
        final List<Connection> connections = new ArrayList<>();
        final CockroachDBConnection snapshot = new CockroachDBConnection(configThatRetriesAtOnce(),
                connectionsThatRecord(new ArrayList<>(), connections, new ArrayList<>()), true);
        final AtomicInteger attempts = new AtomicInteger();

        final String rows = snapshot.withRetries(() -> {
            final Connection session = snapshot.connection();
            if (attempts.incrementAndGet() == 1) {
                when(session.isClosed()).thenReturn(true);
                throw new SQLException("ERROR: query execution canceled", "57014");
            }
            return "rows";
        });

        assertThat(rows).isEqualTo("rows");
        assertThat(attempts).hasValue(2);
        assertThat(connections).hasSize(2);
    }

    @Test
    public void snapshotQueryThatIsCanceledAloneDoesNotRunAgain() throws Exception {
        // A statement timeout or CANCEL QUERY ends the query and leaves its session open.
        final List<Connection> connections = new ArrayList<>();
        final CockroachDBConnection snapshot = new CockroachDBConnection(configThatRetriesAtOnce(),
                connectionsThatRecord(new ArrayList<>(), connections, new ArrayList<>()), true);
        final AtomicInteger attempts = new AtomicInteger();
        final SQLException failure = new SQLException("ERROR: query execution canceled due to statement timeout", "57014");

        assertThatThrownBy(() -> snapshot.withRetries(() -> {
            snapshot.connection();
            attempts.incrementAndGet();
            throw failure;
        })).isSameAs(failure);

        assertThat(attempts).hasValue(1);
        assertThat(connections).hasSize(1);
    }

    @Test
    public void maximumKeyQueryThatLosesItsConnectionRunsAgainOnANewOne() throws Exception {
        final List<List<String>> sessions = new ArrayList<>();
        final List<Connection> connections = new ArrayList<>();
        final JdbcConnection.ConnectionFactory recording = connectionsThatRecord(sessions, connections, new ArrayList<>());
        final String query = "SELECT chunk.\"id\"::STRING AS \"id\" FROM (SELECT \"id\" FROM \"payments\" ORDER BY \"id\" DESC LIMIT 1) AS chunk";
        final ResultSet row = mock(ResultSet.class);
        final CockroachDBConnection snapshot = new CockroachDBConnection(configThatRetriesAtOnce(), jdbcConfig -> {
            final Connection jdbcConnection = recording.connect(jdbcConfig);
            final Statement statement = jdbcConnection.createStatement();
            if (connections.size() == 1) {
                // The driver closes the connection when the query fails with an I/O error.
                when(statement.executeQuery(query)).thenAnswer(invocation -> {
                    when(jdbcConnection.isClosed()).thenReturn(true);
                    throw new SQLException("An I/O error occurred while sending to the backend.", "08006");
                });
            }
            else {
                when(statement.executeQuery(query)).thenReturn(row);
            }
            return jdbcConnection;
        }, true);

        final ResultSet result = snapshot.queryAndMap(query, rs -> rs);

        assertThat(result).isSameAs(row);
        assertThat(connections).hasSize(2);
        assertThat(sessions.get(1)).containsExactly(CHUNK_QUERY_SESSION);
    }

    @Test
    public void chunkQueryThatLosesItsConnectionRunsAgainOnANewOne() throws Exception {
        final List<List<String>> sessions = new ArrayList<>();
        final List<Connection> connections = new ArrayList<>();
        final List<PreparedStatement> prepared = new ArrayList<>();
        final CockroachDBConnectorConfig retrying = configThatRetriesAtOnce();
        final CockroachDBConnection snapshot = new CockroachDBConnection(retrying, connectionsThatRecord(sessions, connections, prepared), true);
        final ChunkQueryBuilder<TableId> queries = snapshot.chunkQueryBuilder(retrying);
        final IncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        context.nextChunkPosition(new Object[]{ "41" });
        context.maximumKey(new Object[]{ "99" });
        final Table table = payments();
        final String sql = queries.buildChunkQuery(context, table, Optional.empty());

        final PreparedStatement statement = queries.readTableChunkStatement(context, table, sql);
        // The driver closes the connection when the query fails with an I/O error.
        when(prepared.get(0).executeQuery()).thenAnswer(invocation -> {
            when(connections.get(0).isClosed()).thenReturn(true);
            throw new SQLException("An I/O error occurred while sending to the backend.", "08006");
        });
        final ResultSet rows = statement.executeQuery();

        assertThat(connections).hasSize(2);
        assertThat(sessions.get(1)).containsExactly(CHUNK_QUERY_SESSION);
        assertThat(prepared).hasSize(2);
        verify(connections.get(1)).prepareStatement(sql);
        // The statement for the new connection has the bounds of the chunk again.
        verify(prepared.get(1)).setObject(1, "41", Types.OTHER);
        verify(prepared.get(1)).setObject(2, "99", Types.OTHER);
        assertThat(rows).isSameAs(prepared.get(1).executeQuery());
        statement.close();
        verify(prepared.get(1)).close();
    }

    @Test
    public void chunkQueryThatFailsForAnotherReasonFailsTheChunk() throws Exception {
        final List<PreparedStatement> prepared = new ArrayList<>();
        final CockroachDBConnectorConfig retrying = configThatRetriesAtOnce();
        final CockroachDBConnection snapshot = new CockroachDBConnection(retrying, connectionsThatRecord(new ArrayList<>(), new ArrayList<>(), prepared), true);
        final ChunkQueryBuilder<TableId> queries = snapshot.chunkQueryBuilder(retrying);
        final IncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        final Table table = payments();
        final SQLException failure = new SQLException("division by zero", "22012");

        final PreparedStatement statement = queries.readTableChunkStatement(context, table, queries.buildChunkQuery(context, table, Optional.empty()));
        when(prepared.get(0).executeQuery()).thenThrow(failure);

        assertThatThrownBy(statement::executeQuery).isSameAs(failure);
        assertThat(prepared).hasSize(1);
    }

    // ---------------------------------------------------------------------------------------
    // A column that a table loses while its incremental snapshot runs (debezium/dbz#3259).
    // A chunk query names the columns of the table definition that the connector has.
    // ---------------------------------------------------------------------------------------

    @Test
    public void chunkQueryThatNamesAColumnThatTheTableHasLostRunsAgainWithoutIt() throws Exception {
        final List<String> statements = new ArrayList<>();
        final List<PreparedStatement> prepared = new ArrayList<>();
        final CockroachDBConnectorConfig retrying = configThatRetriesAtOnce();
        final CockroachDBConnection snapshot = new CockroachDBConnection(retrying,
                connectionsToATableWithTheColumns(statements, prepared, "id", "paid_at", "amount"), true);
        final ChunkQueryBuilder<TableId> queries = snapshot.chunkQueryBuilder(retrying);
        final IncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        context.nextChunkPosition(new Object[]{ "41" });
        context.maximumKey(new Object[]{ "99" });
        final Table table = payments();
        final String sql = queries.buildChunkQuery(context, table, Optional.empty());

        final PreparedStatement statement = queries.readTableChunkStatement(context, table, sql);
        when(prepared.get(0).executeQuery()).thenThrow(new SQLException("ERROR: column \"note\" does not exist", "42703"));
        final ResultSet rows = statement.executeQuery();

        // The chunk query, the query for the columns that the table has, and the chunk query without the column.
        assertThat(statements).hasSize(3);
        assertThat(statements.get(0)).isEqualTo(sql).contains("\"note\"");
        assertThat(statements.get(1)).contains("pg_attribute");
        final Table withoutNote = table.edit().removeColumn("note").create();
        assertThat(statements.get(2)).isEqualTo(queries.buildChunkQuery(context, withoutNote, Optional.empty())).doesNotContain("\"note\"");
        verify(prepared.get(2)).setObject(1, "41", Types.OTHER);
        verify(prepared.get(2)).setObject(2, "99", Types.OTHER);
        assertThat(rows).isSameAs(prepared.get(2).executeQuery());
        statement.close();
        verify(prepared.get(2)).close();
    }

    @Test
    public void chunkQueryThatFailsForAColumnThatTheTableNeverHadFailsTheChunk() throws Exception {
        // The condition of the snapshot signal names a column that does not exist.
        final List<String> statements = new ArrayList<>();
        final List<PreparedStatement> prepared = new ArrayList<>();
        final CockroachDBConnectorConfig retrying = configThatRetriesAtOnce();
        final CockroachDBConnection snapshot = new CockroachDBConnection(retrying,
                connectionsToATableWithTheColumns(statements, prepared, "id", "paid_at", "amount", "note"), true);
        final ChunkQueryBuilder<TableId> queries = snapshot.chunkQueryBuilder(retrying);
        final IncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        final Table table = payments();
        final SQLException failure = new SQLException("ERROR: column \"paid\" does not exist", "42703");

        final PreparedStatement statement = queries.readTableChunkStatement(context, table, queries.buildChunkQuery(context, table, Optional.of("paid")));
        when(prepared.get(0).executeQuery()).thenThrow(failure);

        assertThatThrownBy(statement::executeQuery).isSameAs(failure);
        assertThat(statements).hasSize(2);
    }

    @Test
    public void chunkQueryThatNamesAKeyColumnThatTheTableHasLostFailsTheChunk() throws Exception {
        final List<String> statements = new ArrayList<>();
        final List<PreparedStatement> prepared = new ArrayList<>();
        final CockroachDBConnectorConfig retrying = configThatRetriesAtOnce();
        final CockroachDBConnection snapshot = new CockroachDBConnection(retrying,
                connectionsToATableWithTheColumns(statements, prepared, "paid_at", "amount", "note"), true);
        final ChunkQueryBuilder<TableId> queries = snapshot.chunkQueryBuilder(retrying);
        final IncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        final Table table = payments();
        final SQLException failure = new SQLException("ERROR: column \"id\" does not exist", "42703");

        final PreparedStatement statement = queries.readTableChunkStatement(context, table, queries.buildChunkQuery(context, table, Optional.empty()));
        when(prepared.get(0).executeQuery()).thenThrow(failure);

        assertThatThrownBy(statement::executeQuery).isSameAs(failure);
        assertThat(statements).hasSize(2);
    }

    @Test
    public void chunkQueryOfATableThatIsGoneFailsTheChunk() throws Exception {
        final List<String> statements = new ArrayList<>();
        final List<PreparedStatement> prepared = new ArrayList<>();
        final CockroachDBConnectorConfig retrying = configThatRetriesAtOnce();
        final CockroachDBConnection snapshot = new CockroachDBConnection(retrying, connectionsToATableWithTheColumns(statements, prepared), true);
        final ChunkQueryBuilder<TableId> queries = snapshot.chunkQueryBuilder(retrying);
        final IncrementalSnapshotContext<TableId> context = new SignalBasedIncrementalSnapshotContext<>();
        final Table table = payments();
        final SQLException failure = new SQLException("ERROR: column \"note\" does not exist", "42703");

        final PreparedStatement statement = queries.readTableChunkStatement(context, table, queries.buildChunkQuery(context, table, Optional.empty()));
        when(prepared.get(0).executeQuery()).thenThrow(failure);

        assertThatThrownBy(statement::executeQuery).isSameAs(failure);
        assertThat(statements).hasSize(2);
    }

    @Test
    public void rowOfAChunkQueryWithoutTheLastColumnOfTheTableHasAPlaceForIt() throws Exception {
        // The chunk query left out the column note, which the table has lost.
        final Table table = payments();
        final ResultSet rs = resultWith(
                new String[]{ "id", "jsonb", "7" },
                new String[]{ "paid_at", "jsonb", "\"2026-06-08T09:01:45.883123Z\"" },
                new String[]{ "amount", "jsonb", "1.50" },
                new String[]{ "id", "text", "7" });

        final Object[] row = connection.rowToArray(table, rs, ColumnUtils.toArray(rs, table));

        assertThat(row).hasSize(4);
        assertThat(row[2]).isEqualTo("1.50");
        assertThat(row[3]).isNull();
    }

    /**
     * Connections that record the text of the statements that they prepare, and that answer the query for the
     * columns of a table with the given names.
     */
    private static JdbcConnection.ConnectionFactory connectionsToATableWithTheColumns(List<String> statements, List<PreparedStatement> prepared,
                                                                                      String... columns) {
        return jdbcConfig -> {
            final Connection jdbcConnection = mock(Connection.class);
            when(jdbcConnection.createStatement()).thenReturn(mock(Statement.class));
            when(jdbcConnection.getAutoCommit()).thenReturn(true);
            when(jdbcConnection.prepareStatement(any(String.class))).thenAnswer(invocation -> {
                final String sql = invocation.getArgument(0);
                final PreparedStatement preparedStatement = mock(PreparedStatement.class);
                final ResultSet result = mock(ResultSet.class);
                if (sql.contains("pg_attribute")) {
                    final AtomicInteger row = new AtomicInteger(-1);
                    when(result.next()).thenAnswer(next -> row.incrementAndGet() < columns.length);
                    when(result.getString(1)).thenAnswer(name -> columns[row.get()]);
                }
                when(preparedStatement.executeQuery()).thenReturn(result);
                statements.add(sql);
                prepared.add(preparedStatement);
                return preparedStatement;
            });
            return jdbcConnection;
        };
    }

    private static CockroachDBConnectorConfig configThatRetriesAtOnce() {
        final Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "26257");
        props.put("database.user", "root");
        props.put("database.password", "");
        props.put("database.dbname", "testdb");
        props.put("topic.prefix", "test");
        props.put("connection.retry.delay.ms", "1");
        return new CockroachDBConnectorConfig(Configuration.from(props));
    }

    private static CockroachDBConnectorConfig configWithInitialStatements() {
        final Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "26257");
        props.put("database.user", "root");
        props.put("database.password", "");
        props.put("database.dbname", "testdb");
        props.put("topic.prefix", "test");
        props.put("database.initial.statements", "SET TIME ZONE 'Asia/Kolkata'; SET bytea_output = 'base64'");
        return new CockroachDBConnectorConfig(Configuration.from(props));
    }

    /**
     * Connections that record the statements that they run, one list for every connection, and the statements
     * that they prepare.
     */
    private static JdbcConnection.ConnectionFactory connectionsThatRecord(List<List<String>> sessions, List<Connection> connections,
                                                                          List<PreparedStatement> prepared) {
        return jdbcConfig -> {
            final List<String> statements = new ArrayList<>();
            final Statement statement = mock(Statement.class);
            when(statement.execute(any(String.class))).thenAnswer(invocation -> {
                statements.add(invocation.getArgument(0));
                return false;
            });
            final Connection jdbcConnection = mock(Connection.class);
            when(jdbcConnection.createStatement()).thenReturn(statement);
            when(jdbcConnection.getAutoCommit()).thenReturn(true);
            when(jdbcConnection.prepareStatement(any(String.class))).thenAnswer(invocation -> {
                final PreparedStatement preparedStatement = mock(PreparedStatement.class);
                final ResultSet result = mock(ResultSet.class);
                when(preparedStatement.executeQuery()).thenReturn(result);
                prepared.add(preparedStatement);
                return preparedStatement;
            });
            sessions.add(statements);
            connections.add(jdbcConnection);
            return jdbcConnection;
        };
    }

    private CockroachDBConnection connectionWhoseLookupOfTablesFailsWith(SQLException failure) throws SQLException {
        final DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(metadata.getSearchStringEscape()).thenReturn("\\");
        when(metadata.getTables(any(), any(), any(), any())).thenThrow(failure);
        final Connection jdbcConnection = mock(Connection.class);
        when(jdbcConnection.getMetaData()).thenReturn(metadata);
        return new CockroachDBConnection(config) {
            @Override
            public synchronized Connection connection() {
                return jdbcConnection;
            }
        };
    }
}
