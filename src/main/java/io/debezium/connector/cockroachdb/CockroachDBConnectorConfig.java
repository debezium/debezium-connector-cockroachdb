/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.regex.Pattern;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Width;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.ConfigDefinition;
import io.debezium.config.Configuration;
import io.debezium.config.EnumeratedValue;
import io.debezium.config.Field;
import io.debezium.connector.AbstractSourceInfo;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.connector.cockroachdb.serialization.ChangefeedJsonMapper;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.relational.ColumnFilterMode;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables.TableFilter;
import io.debezium.util.Strings;

/**
 * Configuration class for the CockroachDB connector.
 *
 * @author Virag Tripathi
 */
public class CockroachDBConnectorConfig extends RelationalDatabaseConnectorConfig {

    private static final Logger LOGGER = LoggerFactory.getLogger(CockroachDBConnectorConfig.class);

    protected static final String DATABASE_CONFIG_PREFIX = "database.";
    protected static final int DEFAULT_PORT = 26257;
    protected static final int DEFAULT_SNAPSHOT_FETCH_SIZE = 1024;

    public static final Field PORT = RelationalDatabaseConnectorConfig.PORT.withDefault(DEFAULT_PORT);

    public static final Field SERVER_NAME = Field.create("database.server.name")
            .withDisplayName("Server name")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION))
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.HIGH)
            .withDescription("Unique name that identifies the database server and all recorded offsets, and is used as a prefix for all Kafka topic names.");

    public static final Field ON_CONNECT_STATEMENTS = Field.create(DATABASE_CONFIG_PREFIX + JdbcConfiguration.ON_CONNECT_STATEMENTS)
            .withDisplayName("Initial statements")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withDescription("A semicolon separated list of SQL statements to be executed when a JDBC connection to the database is established. "
                    + "Note that the connector may establish JDBC connections at its own discretion, so this should typically be used for configuration "
                    + "of session parameters only, but not for executing DML statements. Use doubled semicolon (';;') to use a semicolon as a character "
                    + "and not as a delimiter.");

    public static final Field SSL_MODE = Field.create(DATABASE_CONFIG_PREFIX + "sslmode")
            .withDisplayName("SSL mode")
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED_SSL))
            .withEnum(SecureConnectionMode.class, SecureConnectionMode.PREFER)
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.MEDIUM)
            .withDescription("Whether to use an encrypted connection to CockroachDB. Options include: "
                    + "'disable' to use an unencrypted connection; "
                    + "'allow' to try and use an unencrypted connection first and, failing that, a secure (encrypted) connection; "
                    + "'prefer' (the default) to try and use a secure (encrypted) connection first and, failing that, an unencrypted connection; "
                    + "'require' to use a secure (encrypted) connection, and fail if one cannot be established; "
                    + "'verify-ca' like 'required' but additionally verify the server TLS certificate against the configured Certificate Authority "
                    + "(CA) certificates, or fail if no valid matching CA certificates are found; or "
                    + "'verify-full' like 'verify-ca' but additionally verify that the server certificate matches the host to which the connection is attempted.");

    public static final Field SSL_CLIENT_CERT = Field.create(DATABASE_CONFIG_PREFIX + "sslcert")
            .withDisplayName("SSL Client Certificate")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED_SSL))
            .withWidth(Width.LONG)
            .withImportance(Importance.MEDIUM)
            .withDescription("File containing the SSL Certificate for the client. See the Postgres SSL docs for further information");

    public static final Field SSL_CLIENT_KEY = Field.create(DATABASE_CONFIG_PREFIX + "sslkey")
            .withDisplayName("SSL Client Key")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED_SSL))
            .withWidth(Width.LONG)
            .withImportance(Importance.MEDIUM)
            .withDescription("File containing the SSL private key for the client. See the Postgres SSL docs for further information");

    public static final Field SSL_CLIENT_KEY_PASSWORD = Field.create(DATABASE_CONFIG_PREFIX + "sslpassword")
            .withDisplayName("SSL Client Key Password")
            .withType(Type.PASSWORD)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED_SSL))
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.MEDIUM)
            .withDescription("Password to access the client private key from the file specified by 'database.sslkey'. See the Postgres SSL docs for further information");

    public static final Field SSL_ROOT_CERT = Field.create(DATABASE_CONFIG_PREFIX + "sslrootcert")
            .withDisplayName("SSL Root Certificate")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED_SSL))
            .withWidth(Width.LONG)
            .withImportance(Importance.MEDIUM)
            .withDescription("File containing the root certificate(s) against which the server is validated. See the Postgres JDBC SSL docs for further information");

    public static final Field TCP_KEEPALIVE = Field.create(DATABASE_CONFIG_PREFIX + "tcpKeepAlive")
            .withDisplayName("TCP keep-alive probe")
            .withType(Type.BOOLEAN)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withDefault(true)
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("Enable or disable TCP keep-alive probe to avoid dropping TCP connection")
            .withValidation(Field::isBoolean);

    public static final Field STATUS_UPDATE_INTERVAL_MS = Field.create("status.update.interval.ms")
            .withDisplayName("Status update interval (ms)")
            .withType(ConfigDef.Type.INT)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withDefault(10_000)
            .withDescription("How often to send status updates to the server in milliseconds.");

    public static final Field SNAPSHOT_MODE = Field.create("snapshot.mode")
            .withDisplayName("Snapshot mode")
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_SNAPSHOT))
            .withEnum(SnapshotMode.class, SnapshotMode.INITIAL)
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("The criteria for running a snapshot upon startup of the connector. "
                    + "CockroachDB uses native changefeed 'initial_scan' to backfill existing rows. "
                    + "Select one of the following snapshot options: "
                    + "'always': The connector creates a changefeed with initial_scan='yes' every time it starts, backfilling all existing rows before streaming.; "
                    + "'initial' (default): On first start (no prior offset), the changefeed is created with initial_scan='yes'. On restart with an existing offset, it resumes streaming with cursor=<offset>.; "
                    + "'initial_only': The changefeed is created with initial_scan='only'. All existing rows are backfilled, then the connector stops. "
                    + "CockroachDB does not allow updated, diff, or mvcc_timestamp together with initial_scan='only', so "
                    + "cockroachdb.changefeed.include.updated, cockroachdb.changefeed.include.diff, and "
                    + "cockroachdb.changefeed.include.mvcc.timestamp are ignored in this mode. After a completed run, a restart does not scan again. "
                    + "When every captured table is empty, that requires heartbeats (heartbeat.interval.ms), because no record carries the "
                    + "completed snapshot otherwise.; "
                    + "'no_data'/'never': The changefeed is created with initial_scan='no'. Only ongoing changes are streamed.; "
                    + "'when_needed': Like 'initial'. If CockroachDB rejects a stored cursor because its history is no longer available, the connector retries once with an initial scan. Existing rows are re-read, but deletes from the unavailable interval cannot be recovered.; "
                    + "'configuration_based': Delegates to snapshot.mode.configuration.based.* properties.; "
                    + "'custom': Loads a custom snapshotter class.");

    public static final Field SNAPSHOT_ISOLATION_MODE = Field.create("snapshot.isolation.mode")
            .withDisplayName("Snapshot isolation mode")
            .withEnum(SnapshotIsolationMode.class, SnapshotIsolationMode.SERIALIZABLE)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_SNAPSHOT))
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("Controls which transaction isolation level is used. "
                    + "The default is '" + SnapshotIsolationMode.SERIALIZABLE.getValue()
                    + "', which means that serializable isolation level is used. "
                    + "When '" + SnapshotIsolationMode.READ_COMMITTED.getValue()
                    + "' is specified, connector runs the initial snapshot in READ COMMITTED isolation level. ");

    public static final Field SNAPSHOT_LOCKING_MODE = Field.create("snapshot.locking.mode")
            .withDisplayName("Snapshot locking mode")
            .withEnum(SnapshotLockingMode.class, SnapshotLockingMode.NONE)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_SNAPSHOT))
            .withDescription("Controls how the connector holds locks on tables while performing the schema snapshot. The 'shared' "
                    + "which means the connector will hold a table lock that prevents exclusive table access for just the initial portion of the snapshot "
                    + "while the database schemas and other metadata are being read. The remaining work in a snapshot involves selecting all rows from "
                    + "each table, and this is done using a flashback query that requires no locks. However, in some cases it may be desirable to avoid "
                    + "locks entirely which can be done by specifying 'none'. This mode is only safe to use if no schema changes are happening while the "
                    + "snapshot is taken.");

    public static final Field SOURCE_INFO_STRUCT_MAKER = CommonConnectorConfig.SOURCE_INFO_STRUCT_MAKER
            .withDefault(CockroachDBSourceInfoStructMaker.class.getName());

    /**
     * A changefeed does not report which rows a transaction changed together, so the connector cannot provide
     * transaction metadata and refuses the option (debezium/dbz#3269).
     */
    public static final Field PROVIDE_TRANSACTION_METADATA = CommonConnectorConfig.PROVIDE_TRANSACTION_METADATA
            .withValidation(CockroachDBConnectorConfig::validateTransactionMetadata);

    public static final Field UNAVAILABLE_VALUE_PLACEHOLDER = RelationalDatabaseConnectorConfig.UNAVAILABLE_VALUE_PLACEHOLDER
            .withDescription("Placeholder for unavailable values (e.g. for toasted columns).");

    public static final Field READ_ONLY_CONNECTION = Field.create("read.only")
            .withDisplayName("Read only connection")
            .withType(ConfigDef.Type.BOOLEAN)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION))
            .withDefault(false)
            .withWidth(ConfigDef.Width.SHORT)
            .withImportance(ConfigDef.Importance.LOW)
            .withDescription("Switched connector to use alternative methods to deliver signals to Debezium instead "
                    + "of writing to signaling table");

    // Changefeed-specific configuration fields.
    // Note: the changefeed envelope is intentionally not configurable. The connector parses only
    // the CockroachDB 'enriched' envelope (it relies on the 'op' and 'ts_ns' fields it provides),
    // so the connector always creates changefeeds with envelope='enriched' (see
    // CockroachDBStreamingChangeEventSource#buildSinkChangefeedQuery). Exposing it as an option
    // would only let a user select a value the connector cannot parse.
    public static final Field CHANGEFEED_RESOLVED_INTERVAL = Field.create("cockroachdb.changefeed.resolved.interval")
            .withDisplayName("Changefeed resolved interval")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault("10s")
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withDescription("The interval for resolved timestamp messages. Format: '10s', '1m', etc.");

    public static final Field CHANGEFEED_INCLUDE_UPDATED = Field.create("cockroachdb.changefeed.include.updated")
            .withDisplayName("Include updated timestamps")
            .withType(Type.BOOLEAN)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault(false)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("Whether to emit the timestamp of the CockroachDB 'updated' option as source.ts_hlc. "
                    + "The connector creates every changefeed with that option, which adds a timestamp to each "
                    + "changefeed message, and uses the timestamp to tell rows of an initial scan from rows that are "
                    + "inserted afterwards and to recognize events that CockroachDB delivers more than once.");

    public static final Field CHANGEFEED_INCLUDE_MVCC_TIMESTAMP = Field.create("cockroachdb.changefeed.include.mvcc.timestamp")
            .withDisplayName("Include MVCC timestamp")
            .withType(Type.BOOLEAN)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault(false)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("Whether to create the changefeed with the mvcc_timestamp option, so that each change event, "
                    + "including initial scan events, carries the MVCC commit timestamp of the row. The value is "
                    + "emitted as source.ts_hlc. Requires 'source' in cockroachdb.changefeed.enriched.properties. "
                    + "Ignored when snapshot.mode is initial_only, because CockroachDB does not allow mvcc_timestamp "
                    + "together with initial_scan='only'.");

    public static final Field CHANGEFEED_INCLUDE_DIFF = Field.create("cockroachdb.changefeed.include.diff")
            .withDisplayName("Include diff information")
            .withType(Type.BOOLEAN)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault(false)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("Whether to include before/after diff information in changefeed events.");

    public static final Field CHANGEFEED_ENRICHED_PROPERTIES = Field.create("cockroachdb.changefeed.enriched.properties")
            .withDisplayName("Changefeed enriched properties")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault("source")
            .withWidth(Width.LONG)
            .withImportance(Importance.MEDIUM)
            .withDescription("Comma-separated enriched envelope properties to request, passed through verbatim to the "
                    + "CockroachDB CREATE CHANGEFEED statement (only applicable when the envelope is 'enriched'). "
                    + "CockroachDB owns the set of valid values (currently 'source' and 'schema') and validates them "
                    + "when the changefeed is created. The connector defaults to 'source' because that block carries the "
                    + "originating database, schema, table, and timestamp, which is useful when inspecting the "
                    + "intermediate topics or when other tools also consume them. The connector derives its own schemas "
                    + "from JDBC table discovery and identifies each event's table from the topic it arrives on, so it "
                    + "does not read the 'schema' block; any value beyond 'source' is passed through for other consumers "
                    + "but is not used by the connector. The connector reads the timestamp of the 'updated' option from "
                    + "the 'source' block to tell rows of an initial scan from rows that are inserted afterwards and to "
                    + "recognize events that CockroachDB delivers more than once. The value must include 'source' for a "
                    + "sinkless changefeed, where the connector also reads the table of each event from that block, and "
                    + "when cockroachdb.changefeed.include.updated or cockroachdb.changefeed.include.mvcc.timestamp is "
                    + "enabled.")
            .withValidation(CockroachDBConnectorConfig::validateEnrichedProperties);

    public static final Field CHANGEFEED_CURSOR = Field.create("cockroachdb.changefeed.cursor")
            .withDisplayName("Changefeed cursor")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault("now")
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.HIGH)
            .withDescription("The cursor position to start changefeed from. Use 'now' for current time or a timestamp.");

    public static final Field CHANGEFEED_BATCH_SIZE = Field.create("cockroachdb.changefeed.batch.size")
            .withDisplayName("Changefeed batch size")
            .withType(Type.INT)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault(1000)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withValidation(Field::isPositiveInteger)
            .withDescription("The batch size for changefeed processing.");

    public static final Field CHANGEFEED_POLL_INTERVAL = Field.create("cockroachdb.changefeed.poll.interval.ms")
            .withDisplayName("Changefeed poll interval (ms)")
            .withType(Type.LONG)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault(100L)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withValidation(Field::isNonNegativeLong)
            .withDescription("The poll interval in milliseconds for changefeed processing.");

    public static final Field CHANGEFEED_SINK_TYPE = Field.create("cockroachdb.changefeed.sink.type")
            .withDisplayName("Changefeed sink type")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault("kafka")
            .withWidth(Width.SHORT)
            .withImportance(Importance.HIGH)
            .withValidation(CockroachDBConnectorConfig::validateChangefeedSinkType)
            .withDescription("How the connector receives changefeed events. "
                    + "'kafka' (default): CockroachDB pushes the changefeed to an intermediate Kafka cluster "
                    + "(set via cockroachdb.changefeed.sink.uri) and the connector consumes it. "
                    + "'sinkless': the connector runs a CockroachDB sinkless changefeed (CREATE CHANGEFEED without INTO) "
                    + "and streams change events directly over its SQL connection, with no intermediate Kafka cluster; "
                    + "cockroachdb.changefeed.sink.uri is not used in this mode. "
                    + "Planned: 'webhook', 'pubsub', 'cloudstorage'.");

    public static final Field CHANGEFEED_SINK_URI = Field.create("cockroachdb.changefeed.sink.uri")
            .withDisplayName("Changefeed sink URI")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.LONG)
            .withImportance(Importance.HIGH)
            .withValidation(CockroachDBConnectorConfig::validateChangefeedSinkUri)
            .withDescription("The URI for the changefeed sink (required). Format depends on sink type: "
                    + "'kafka://host:port' for Kafka, "
                    + "'pubsub://project:topic' for Pub/Sub, "
                    + "'webhook://url' for Webhook, "
                    + "'cloudstorage://bucket' for Cloud Storage. "
                    + "Do not set the topic_name or topic_prefix query parameters here; the connector manages "
                    + "intermediate topic naming through cockroachdb.changefeed.sink.topic.prefix.");

    public static final Field CHANGEFEED_SINK_TOPIC_PREFIX = Field.create("cockroachdb.changefeed.sink.topic.prefix")
            .withDisplayName("Changefeed sink topic prefix")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault("")
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.MEDIUM)
            .withDescription("Prefix prepended to the intermediate changefeed topic names. The connector uses the value "
                    + "verbatim, so the resulting topics are named <prefix><database>.<schema>.<table>. Include your own "
                    + "separator if you want one (for example 'crdb.' yields 'crdb.mydb.public.orders', and 'env-prod-' "
                    + "yields 'env-prod-mydb.public.orders'). If not specified, defaults to the value of 'topic.prefix' "
                    + "followed by a dot.");

    public static final Field CHANGEFEED_MAX_TABLES_PER_CHANGEFEED = Field.create("cockroachdb.changefeed.max.tables.per.changefeed")
            .withDisplayName("Maximum tables per changefeed")
            .withType(Type.INT)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault(0)
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withValidation(Field::isNonNegativeInteger)
            .withDescription("Maximum number of tables to include in a single CockroachDB changefeed. "
                    + "The default of 0 places all configured tables in one changefeed. When set to a positive value, "
                    + "the connector splits the captured tables into multiple changefeeds of at most this many tables "
                    + "each, which avoids the performance coupling CockroachDB warns about when one changefeed watches "
                    + "very many tables. Smaller values reduce coupling but create more changefeed jobs, so balance this "
                    + "against CockroachDB's recommended limit on the number of changefeed jobs per cluster (see the "
                    + "CockroachDB changefeed documentation for current guidance).");

    public static final Field CHANGEFEED_KAFKA_BOOTSTRAP_SERVERS = Field.create("cockroachdb.changefeed.kafka.bootstrap.servers")
            .withDisplayName("Kafka consumer bootstrap servers")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.LONG)
            .withImportance(Importance.MEDIUM)
            .withDescription("Bootstrap servers for the Kafka consumer that reads changefeed events. "
                    + "When not set, derived from the changefeed sink URI. "
                    + "Use this when CockroachDB connects to Kafka via internal DNS (e.g. kafka:9092) "
                    + "but the connector JVM requires an external address (e.g. localhost:29092).");

    public static final Field CHANGEFEED_KAFKA_CONSUMER_GROUP_PREFIX = Field.create("cockroachdb.changefeed.kafka.consumer.group.prefix")
            .withDisplayName("Kafka consumer group ID")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault("cockroachdb-connector")
            .withWidth(Width.MEDIUM)
            .withImportance(Importance.LOW)
            .withDescription("Kafka consumer group ID used when consuming changefeed events. "
                    + "Defaults to 'cockroachdb-connector'. Should be unique per connector instance "
                    + "when multiple connectors share the same intermediate Kafka cluster.");

    public static final Field CHANGEFEED_KAFKA_POLL_TIMEOUT_MS = Field.create("cockroachdb.changefeed.kafka.poll.timeout.ms")
            .withDisplayName("Kafka consumer poll timeout (ms)")
            .withType(Type.LONG)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault(100L)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("Maximum time in milliseconds to block in each Kafka consumer poll() call.");

    public static final Field CHANGEFEED_KAFKA_AUTO_OFFSET_RESET = Field.create("cockroachdb.changefeed.kafka.auto.offset.reset")
            .withDisplayName("Kafka consumer auto offset reset")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault("earliest")
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("What to do when there is no initial offset in Kafka. "
                    + "Options: 'earliest' (start from beginning), 'latest' (start from end).");

    public static final Field CHANGEFEED_KAFKA_CONSUMER_OFFSET_COMMIT_ENABLED = Field.create("cockroachdb.changefeed.kafka.consumer.offset.commit.enabled")
            .withDisplayName("Kafka consumer offset commit enabled")
            .withType(Type.BOOLEAN)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withDefault(false)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("Whether the connector also commits its consumed positions to the Kafka consumer "
                    + "group after each processed batch, so that external lag tooling such as "
                    + "kafka-consumer-groups reflects the connector's progress on the intermediate topics. "
                    + "Disabled by default. The connector always resumes from the positions stored in the "
                    + "Debezium offsets, never from the group, so this option has no effect on delivery "
                    + "semantics.");

    /**
     * Prefix for the properties that add one option each to the {@code WITH} clause of
     * {@code CREATE CHANGEFEED}: {@code cockroachdb.changefeed.option.<name>=<value>}. The connector writes
     * the option as {@code <name> = '<value>'} and quotes the value itself. A property without a value gives
     * an option without one, for example {@code protect_data_from_gc_on_pause}.
     */
    public static final String CHANGEFEED_OPTION_PREFIX = "cockroachdb.changefeed.option.";

    public static final Field CHANGEFEED_SINK_OPTIONS = Field.create("cockroachdb.changefeed.sink.options")
            .withDisplayName("Changefeed sink options")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withValidation(CockroachDBConnectorConfig::warnThatSinkOptionsAreDeprecated)
            .withDescription("Deprecated, use one " + CHANGEFEED_OPTION_PREFIX + "<name> property per option. "
                    + "Additional CockroachDB changefeed options, comma-separated, that the connector adds "
                    + "to the WITH clause of CREATE CHANGEFEED exactly as they are written here. CockroachDB takes most "
                    + "option values as quoted strings. Example: min_checkpoint_frequency = '10s', "
                    + "protect_data_from_gc_on_pause. An option that the connector sets itself, such as envelope, "
                    + "cursor, initial_scan, or resolved, keeps the connector's value. The option split_column_families "
                    + "is left out, because the connector cannot read a changefeed that is split by column family.");

    private static int warnThatSinkOptionsAreDeprecated(Configuration config, Field field, Field.ValidationOutput problems) {
        final String value = config.getString(field);
        if (value != null && !value.trim().isEmpty()) {
            LOGGER.warn("The property {} is deprecated and will be removed in a future release. Set one property per "
                    + "changefeed option instead, for example {}min_checkpoint_frequency=10s.", field.name(), CHANGEFEED_OPTION_PREFIX);
        }
        return 0;
    }

    public static final Field CHANGEFEED_KAFKA_SINK_CONFIG = Field.create("cockroachdb.changefeed.kafka.sink.config")
            .withDisplayName("Changefeed kafka sink config")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.LONG)
            .withImportance(Importance.LOW)
            .withValidation(CockroachDBConnectorConfig::validateKafkaSinkConfig)
            .withDescription("JSON value for the CockroachDB kafka_sink_config changefeed option, which tunes "
                    + "how the changefeed batches and flushes writes to the intermediate Kafka sink. "
                    + "Example: {\"Flush\": {\"Messages\": 100, \"Frequency\": \"500ms\"}}. "
                    + "Only used when cockroachdb.changefeed.sink.type is kafka.");

    private static int validateKafkaSinkConfig(Configuration config, Field field, Field.ValidationOutput problems) {
        String value = config.getString(field);
        if (value == null || value.trim().isEmpty()) {
            return 0;
        }
        try {
            ChangefeedJsonMapper.create().readTree(value);
            return 0;
        }
        catch (Exception e) {
            problems.accept(field, value, "must be a valid JSON document");
            return 1;
        }
    }

    private static final Pattern PEM_CERTIFICATE = Pattern.compile("-----BEGIN (?:[A-Z0-9]{1,20} ){0,3}CERTIFICATE-----");
    private static final Pattern PEM_PRIVATE_KEY = Pattern.compile("-----BEGIN (?:[A-Z0-9]{1,20} ){0,3}PRIVATE KEY-----");

    public static final Field CHANGEFEED_SINK_TLS_CA_CERT_FILE = Field.create("cockroachdb.changefeed.sink.tls.ca.cert.file")
            .withDisplayName("Changefeed sink CA certificate file")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.LONG)
            .withImportance(Importance.MEDIUM)
            .withValidation(CockroachDBConnectorConfig::validateOptionalCertificateFile)
            .withDescription("Path to a PEM-encoded CA certificate file. "
                    + "When set, the connector reads the file, base64-encodes it, and adds the CA "
                    + "certificate to the changefeed sink URI in the form expected by the configured "
                    + "sink type (for example, 'ca_cert=...' for Kafka sinks). Overrides any equivalent "
                    + "query parameter already present in 'cockroachdb.changefeed.sink.uri'.");

    public static final Field CHANGEFEED_SINK_TLS_CLIENT_CERT_FILE = Field.create("cockroachdb.changefeed.sink.tls.client.cert.file")
            .withDisplayName("Changefeed sink client certificate file")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.LONG)
            .withImportance(Importance.MEDIUM)
            .withValidation(CockroachDBConnectorConfig::validateOptionalCertificateFile)
            .withDescription("Path to a PEM-encoded client certificate file. "
                    + "When set, the connector reads the file, base64-encodes it, and adds the client "
                    + "certificate to the changefeed sink URI in the form expected by the configured "
                    + "sink type (for example, 'client_cert=...' for Kafka sinks). Overrides any equivalent "
                    + "query parameter already present in 'cockroachdb.changefeed.sink.uri'.");

    public static final Field CHANGEFEED_SINK_TLS_CLIENT_KEY_FILE = Field.create("cockroachdb.changefeed.sink.tls.client.key.file")
            .withDisplayName("Changefeed sink client key file")
            .withType(Type.STRING)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTOR_ADVANCED))
            .withWidth(Width.LONG)
            .withImportance(Importance.MEDIUM)
            .withValidation(CockroachDBConnectorConfig::validateOptionalPrivateKeyFile)
            .withDescription("Path to a PEM-encoded client private key file. "
                    + "When set, the connector reads the file, base64-encodes it, and adds the client "
                    + "key to the changefeed sink URI in the form expected by the configured sink type "
                    + "(for example, 'client_key=...' for Kafka sinks). Overrides any equivalent query "
                    + "parameter already present in 'cockroachdb.changefeed.sink.uri'. Setting any of "
                    + "the three sink TLS file options also implies 'tls_enabled=true' on the sink URI.");

    // Connection-related configuration fields
    public static final Field CONNECTION_TIMEOUT_MS = Field.create("connection.timeout.ms")
            .withDisplayName("Connection timeout (ms)")
            .withType(Type.LONG)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withDefault(30000L)
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withValidation(Field::isNonNegativeLong)
            .withDescription("How long to wait for a connection to be established in milliseconds.");

    public static final Field CONNECTION_RETRY_DELAY_MS = Field.create("connection.retry.delay.ms")
            .withDisplayName("Connection retry delay (ms)")
            .withType(Type.LONG)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withDefault(1000L)
            .withWidth(Width.SHORT)
            .withImportance(Importance.LOW)
            .withDescription("Base delay in milliseconds between connection retry attempts. "
                    + "The actual delay is multiplied by the attempt number (linear backoff).");

    public static final Field CONNECTION_MAX_RETRIES = Field.create("connection.max.retries")
            .withDisplayName("Connection max retries")
            .withType(Type.INT)
            .withGroup(Field.createGroupEntry(Field.Group.CONNECTION_ADVANCED))
            .withDefault(3)
            .withWidth(Width.SHORT)
            .withImportance(Importance.MEDIUM)
            .withValidation(Field::isPositiveInteger)
            .withDescription("Maximum number of connection retry attempts before giving up.");

    /**
     * Prefix for passthrough properties applied to the connector's internal changefeed
     * Kafka consumer, with the prefix stripped.
     */
    public static final String CHANGEFEED_KAFKA_CONSUMER_OVERRIDE_PREFIX = "cockroachdb.changefeed.kafka.consumer.override.";

    /**
     * Returns the changefeed Kafka consumer passthrough properties as a configuration
     * subset with {@link #CHANGEFEED_KAFKA_CONSUMER_OVERRIDE_PREFIX} stripped. Typed
     * facade over the raw configuration, which core plans to stop exposing publicly.
     */
    @SuppressWarnings("deprecation")
    public Configuration getChangefeedKafkaConsumerOverrides() {
        return getConfig().subset(CHANGEFEED_KAFKA_CONSUMER_OVERRIDE_PREFIX, true);
    }

    private static final ConfigDefinition CONFIG_DEFINITION = RelationalDatabaseConnectorConfig.CONFIG_DEFINITION.edit()
            .name("CockroachDB")
            .group(Field.Group.CONNECTION,
                    SERVER_NAME,
                    HOSTNAME,
                    PORT,
                    USER,
                    PASSWORD,
                    DATABASE_NAME,
                    READ_ONLY_CONNECTION)
            .group(Field.Group.CONNECTION_ADVANCED,
                    TCP_KEEPALIVE,
                    ON_CONNECT_STATEMENTS,
                    STATUS_UPDATE_INTERVAL_MS,
                    CONNECTION_TIMEOUT_MS,
                    CONNECTION_RETRY_DELAY_MS,
                    CONNECTION_MAX_RETRIES)
            .group(Field.Group.CONNECTION_ADVANCED_SSL,
                    SSL_MODE,
                    SSL_CLIENT_CERT,
                    SSL_CLIENT_KEY_PASSWORD,
                    SSL_ROOT_CERT,
                    SSL_CLIENT_KEY)
            .group(Field.Group.CONNECTOR_SNAPSHOT,
                    SNAPSHOT_MODE,
                    SNAPSHOT_ISOLATION_MODE,
                    SNAPSHOT_LOCKING_MODE)
            .group(Field.Group.CONNECTOR,
                    UNAVAILABLE_VALUE_PLACEHOLDER,
                    SOURCE_INFO_STRUCT_MAKER)
            .group(Field.Group.CONNECTOR_ADVANCED,
                    CHANGEFEED_RESOLVED_INTERVAL,
                    CHANGEFEED_INCLUDE_UPDATED,
                    CHANGEFEED_INCLUDE_DIFF,
                    CHANGEFEED_INCLUDE_MVCC_TIMESTAMP,
                    CHANGEFEED_ENRICHED_PROPERTIES,
                    CHANGEFEED_CURSOR,
                    CHANGEFEED_BATCH_SIZE,
                    CHANGEFEED_POLL_INTERVAL,
                    CHANGEFEED_SINK_TYPE,
                    CHANGEFEED_SINK_URI,
                    CHANGEFEED_SINK_TOPIC_PREFIX,
                    CHANGEFEED_SINK_OPTIONS,
                    CHANGEFEED_KAFKA_SINK_CONFIG,
                    CHANGEFEED_KAFKA_CONSUMER_GROUP_PREFIX,
                    CHANGEFEED_KAFKA_POLL_TIMEOUT_MS,
                    CHANGEFEED_KAFKA_AUTO_OFFSET_RESET,
                    CHANGEFEED_KAFKA_CONSUMER_OFFSET_COMMIT_ENABLED,
                    CHANGEFEED_KAFKA_BOOTSTRAP_SERVERS,
                    CHANGEFEED_SINK_TLS_CA_CERT_FILE,
                    CHANGEFEED_SINK_TLS_CLIENT_CERT_FILE,
                    CHANGEFEED_SINK_TLS_CLIENT_KEY_FILE,
                    CHANGEFEED_MAX_TABLES_PER_CHANGEFEED,
                    PROVIDE_TRANSACTION_METADATA)
            .create();

    public static final Field.Set ALL_FIELDS = Field.setOf(CONFIG_DEFINITION.all());

    /**
     * The set of predefined Snapshotter options or aliases.
     */
    public enum SnapshotMode implements EnumeratedValue {

        /**
         * Always perform a snapshot when starting.
         */
        ALWAYS("always"),

        /**
         * Perform a snapshot only upon initial startup of a connector.
         */
        INITIAL("initial"),

        /**
         * Never perform a snapshot and only receive logical changes.
         * @deprecated to be removed in Debezium 3.0, replaced by {{@link #NO_DATA}}
         */
        @Deprecated
        NEVER("never"),

        /**
         * Never perform a snapshot and only receive logical changes.
         */
        NO_DATA("no_data"),

        /**
         * Perform a snapshot and then stop before attempting to receive any logical changes.
         */
        INITIAL_ONLY("initial_only"),

        /**
         * Perform a snapshot when it is needed.
         */
        WHEN_NEEDED("when_needed"),

        /**
         * Allows control over snapshots by setting connectors properties prefixed with 'snapshot.mode.configuration.based'.
         */
        CONFIGURATION_BASED("configuration_based"),

        /**
         * Inject a custom snapshotter, which allows for more control over snapshots.
         */
        CUSTOM("custom");

        private final String value;

        SnapshotMode(String value) {
            this.value = value;

        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static SnapshotMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();

            // Handle deprecated "never" value by mapping to NO_DATA
            if ("never".equalsIgnoreCase(value)) {
                return NO_DATA;
            }

            for (SnapshotMode option : SnapshotMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }
            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @param defaultValue the default value; may be null
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static SnapshotMode parse(String value, String defaultValue) {
            SnapshotMode mode = parse(value);
            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }
            return mode;
        }
    }

    /**
     * The set of predefined snapshot isolation mode options.
     */
    public enum SnapshotIsolationMode implements EnumeratedValue {

        /**
         * This mode uses SERIALIZABLE isolation level (default for CockroachDB).
         */
        SERIALIZABLE("serializable"),

        /**
         * This mode uses READ COMMITTED isolation level.
         */
        READ_COMMITTED("read_committed");

        private final String value;

        SnapshotIsolationMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static SnapshotIsolationMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();
            for (SnapshotIsolationMode option : SnapshotIsolationMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }
            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value        the configuration property value; may not be null
         * @param defaultValue the default value; may be null
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static SnapshotIsolationMode parse(String value, String defaultValue) {
            SnapshotIsolationMode mode = parse(value);
            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }
            return mode;
        }
    }

    /**
     * The set of predefined SecureConnectionMode options or aliases.
     */
    public enum SecureConnectionMode implements EnumeratedValue {

        /**
         * Establish an unencrypted connection
         *
         * see the {@code sslmode} Postgres JDBC driver option
         */
        DISABLED("disable"),

        /**
         * Establish an unencrypted connection first.
         * Establish a secure connection next if an unencrypted connection cannot be established
         *
         * see the {@code sslmode} Postgres JDBC driver option
         */
        ALLOW("allow"),

        /**
         * Establish a secure connection first.
         * Establish an unencrypted connection next if a secure connection cannot be established
         *
         * see the {@code sslmode} Postgres JDBC driver option
         */
        PREFER("prefer"),

        /**
         * Establish a secure connection if the server supports secure connections.
         * The connection attempt fails if a secure connection cannot be established
         *
         * see the {@code sslmode} Postgres JDBC driver option
         */
        REQUIRED("require"),

        /**
         * Like REQUIRED, but additionally verify the server TLS certificate against the configured Certificate Authority
         * (CA) certificates. The connection attempt fails if no valid matching CA certificates are found.
         *
         * see the {@code sslmode} Postgres JDBC driver option
         */
        VERIFY_CA("verify-ca"),

        /**
         * Like VERIFY_CA, but additionally verify that the server certificate matches the host to which the connection is
         * attempted.
         *
         * see the {@code sslmode} Postgres JDBC driver option
         */
        VERIFY_FULL("verify-full");

        private final String value;

        SecureConnectionMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @return the matching option, or null if no match is found
         */
        public static SecureConnectionMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();
            for (SecureConnectionMode option : SecureConnectionMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }
            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be null
         * @param defaultValue the default value; may be null
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static SecureConnectionMode parse(String value, String defaultValue) {
            SecureConnectionMode mode = parse(value);
            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }
            return mode;
        }
    }

    public enum SnapshotLockingMode implements EnumeratedValue {
        /**
         * This mode will lock in ACCESS SHARE MODE to avoid concurrent schema changes during the snapshot, and
         * this does not prevent writes to the table, but prevents changes to the table's schema.
         */
        SHARED("shared"),

        /**
         * This mode will avoid using ANY table locks during the snapshot process.
         * This mode should be used carefully only when no schema changes are to occur.
         */
        NONE("none"),

        CUSTOM("custom");

        private final String value;

        SnapshotLockingMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be {@code null}
         * @return the matching option, or null if no match is found
         */
        public static SnapshotLockingMode parse(String value) {
            if (value == null) {
                return null;
            }
            value = value.trim();
            for (SnapshotLockingMode option : SnapshotLockingMode.values()) {
                if (option.getValue().equalsIgnoreCase(value)) {
                    return option;
                }
            }
            return null;
        }

        /**
         * Determine if the supplied value is one of the predefined options.
         *
         * @param value the configuration property value; may not be {@code null}
         * @param defaultValue the default value; may be {@code null}
         * @return the matching option, or null if no match is found and the non-null default is invalid
         */
        public static SnapshotLockingMode parse(String value, String defaultValue) {
            SnapshotLockingMode mode = parse(value);
            if (mode == null && defaultValue != null) {
                mode = parse(defaultValue);
            }
            return mode;
        }
    }

    private final String databaseName;
    private final SnapshotMode snapshotMode;
    private final SnapshotIsolationMode snapshotIsolationMode;
    private final SnapshotLockingMode snapshotLockingMode;
    private final boolean readOnlyConnection;
    protected final Configuration config;

    public CockroachDBConnectorConfig(Configuration config) {
        super(
                config,
                new SystemTablesPredicate(),
                x -> x.schema() + "." + x.table(),
                DEFAULT_SNAPSHOT_FETCH_SIZE,
                ColumnFilterMode.SCHEMA,
                false);
        this.config = config;
        this.databaseName = config.getString(DATABASE_NAME);

        SnapshotMode parsedSnapshotMode = SnapshotMode.parse(config.getString(SNAPSHOT_MODE));
        this.snapshotMode = parsedSnapshotMode != null ? parsedSnapshotMode : SnapshotMode.INITIAL;

        SnapshotIsolationMode parsedIsolation = SnapshotIsolationMode.parse(config.getString(SNAPSHOT_ISOLATION_MODE));
        this.snapshotIsolationMode = parsedIsolation != null ? parsedIsolation : SnapshotIsolationMode.SERIALIZABLE;

        SnapshotLockingMode parsedLocking = SnapshotLockingMode.parse(config.getString(SNAPSHOT_LOCKING_MODE));
        this.snapshotLockingMode = parsedLocking != null ? parsedLocking : SnapshotLockingMode.NONE;

        this.readOnlyConnection = config.getBoolean(READ_ONLY_CONNECTION);

        LOGGER.debug("CockroachDB config: database={}, snapshotMode={}, snapshotIsolation={}, readOnly={}, sinkType={}",
                databaseName, this.snapshotMode.getValue(), this.snapshotIsolationMode.getValue(),
                readOnlyConnection, config.getString(CHANGEFEED_SINK_TYPE));
    }

    public String getDatabaseName() {
        return databaseName;
    }

    @Override
    public SnapshotMode getSnapshotMode() {
        return this.snapshotMode;
    }

    public SnapshotIsolationMode getSnapshotIsolationMode() {
        return this.snapshotIsolationMode;
    }

    @Override
    public Optional<SnapshotLockingMode> getSnapshotLockingMode() {
        return Optional.ofNullable(snapshotLockingMode);
    }

    @Override
    public byte[] getUnavailableValuePlaceholder() {
        String placeholder = config.getString(UNAVAILABLE_VALUE_PLACEHOLDER);
        if (placeholder == null) {
            return new byte[0];
        }
        if (placeholder.startsWith("hex:")) {
            return Strings.hexStringToByteArray(placeholder.substring(4));
        }
        return placeholder.getBytes();
    }

    @Override
    public String getContextName() {
        return Module.contextName();
    }

    @Override
    public String getConnectorName() {
        return Module.name();
    }

    @Override
    protected SourceInfoStructMaker<? extends AbstractSourceInfo> getSourceInfoStructMaker(Version version) {
        return getSourceInfoStructMaker(SOURCE_INFO_STRUCT_MAKER, Module.name(), Module.version(), this);
    }

    public static ConfigDef configDef() {
        return CONFIG_DEFINITION.configDef();
    }

    /**
     * The connector reads the {@code source} block of the changefeed events. A sinkless changefeed sends
     * the events of all tables in one stream, and their table is in that block. The timestamp that is
     * emitted as {@code source.ts_hlc} is in it as well.
     */
    private static int validateEnrichedProperties(Configuration config, Field field, Field.ValidationOutput problems) {
        final String value = config.getString(field);
        if (hasSourceProperty(value)) {
            return 0;
        }
        if ("sinkless".equals(config.getString(CHANGEFEED_SINK_TYPE))) {
            problems.accept(field, value, "Must include 'source' for a sinkless changefeed: the connector reads the table of "
                    + "each event from the source block.");
            return 1;
        }
        // snapshot.mode=initial_only ignores both properties, because CockroachDB does not allow their
        // options together with initial_scan='only'.
        final boolean ignoresRowTimestamps = SnapshotMode.INITIAL_ONLY.getValue().equalsIgnoreCase(config.getString(SNAPSHOT_MODE));
        for (Field rowTimestamp : List.of(CHANGEFEED_INCLUDE_UPDATED, CHANGEFEED_INCLUDE_MVCC_TIMESTAMP)) {
            if (!ignoresRowTimestamps && config.getBoolean(rowTimestamp)) {
                problems.accept(field, value, "Must include 'source' when " + rowTimestamp.name() + " is enabled: the "
                        + "connector reads the timestamp that it emits as source.ts_hlc from the source block.");
                return 1;
            }
        }
        return 0;
    }

    private static boolean hasSourceProperty(String enrichedProperties) {
        return enrichedProperties != null
                && Arrays.stream(enrichedProperties.split(",")).anyMatch(property -> "source".equals(property.trim()));
    }

    private static int validateTransactionMetadata(Configuration config, Field field, Field.ValidationOutput problems) {
        if (config.getBoolean(field)) {
            problems.accept(field, config.getString(field), "The connector cannot provide transaction metadata, because a CockroachDB changefeed "
                    + "does not report which rows a transaction changed together. Remove the property or set it to false");
            return 1;
        }
        return 0;
    }

    private static int validateChangefeedSinkType(Configuration config, Field field, Field.ValidationOutput problems) {
        String value = config.getString(field);
        if (value != null && !value.equals("kafka") && !value.equals("sinkless")) {
            problems.accept(field, value, "Must be 'kafka' or 'sinkless'. Planned: webhook, pubsub, cloudstorage");
            return 1;
        }
        return 0;
    }

    /**
     * Rejects sink URIs that try to control topic naming directly. The connector manages the
     * intermediate topic names itself (via {@code cockroachdb.changefeed.sink.topic.prefix} plus
     * {@code full_table_name}) and subscribes its consumer to exactly those names. A user-supplied
     * {@code topic_name} or {@code topic_prefix} in the sink URI would silently disagree with what
     * the connector consumes and yield zero events, so we fail fast with guidance instead.
     */
    private static int validateChangefeedSinkUri(Configuration config, Field field, Field.ValidationOutput problems) {
        String value = config.getString(field);
        if (value == null) {
            return 0;
        }
        String lower = value.toLowerCase(Locale.ROOT);
        if (lower.contains("topic_name=") || lower.contains("topic_prefix=")) {
            problems.accept(field, ChangefeedSinkUri.mask(value), "Do not set 'topic_name' or 'topic_prefix' in the sink URI. The connector "
                    + "manages intermediate topic naming; use the 'cockroachdb.changefeed.sink.topic.prefix' property "
                    + "(or 'topic.prefix') to control the topic prefix.");
            return 1;
        }
        return 0;
    }

    private static int validateOptionalCertificateFile(Configuration config, Field field, Field.ValidationOutput problems) {
        return validateOptionalPemFile(config, field, problems, PEM_CERTIFICATE, "a PEM certificate");
    }

    private static int validateOptionalPrivateKeyFile(Configuration config, Field field, Field.ValidationOutput problems) {
        return validateOptionalPemFile(config, field, problems, PEM_PRIVATE_KEY, "a PEM private key");
    }

    /**
     * CockroachDB accepts PEM content only for the TLS parameters of a Kafka sink. A file with other content
     * is refused here, and not when CockroachDB refuses the changefeed. The sink TLS files are used for a
     * Kafka sink only, so the other sink types keep the check for a readable file.
     */
    private static int validateOptionalPemFile(Configuration config, Field field, Field.ValidationOutput problems, Pattern block, String what) {
        final int errors = validateOptionalReadableFile(config, field, problems);
        final String value = config.getString(field);
        if (errors > 0 || value == null || value.isEmpty() || !"kafka".equalsIgnoreCase(config.getString(CHANGEFEED_SINK_TYPE))) {
            return errors;
        }
        try {
            final String content = new String(Files.readAllBytes(Path.of(value)), StandardCharsets.ISO_8859_1);
            if (!block.matcher(content).find()) {
                problems.accept(field, value, "File does not contain " + what + ": " + value);
                return 1;
            }
        }
        catch (IOException e) {
            problems.accept(field, value, "File cannot be read: " + value);
            return 1;
        }
        return 0;
    }

    private static int validateOptionalReadableFile(Configuration config, Field field, Field.ValidationOutput problems) {
        String value = config.getString(field);
        if (value == null || value.isEmpty()) {
            return 0;
        }
        java.nio.file.Path path;
        try {
            path = java.nio.file.Path.of(value);
        }
        catch (java.nio.file.InvalidPathException e) {
            problems.accept(field, value, "Value is not a valid file path: " + e.getMessage());
            return 1;
        }
        if (!java.nio.file.Files.isReadable(path)) {
            problems.accept(field, value, "File does not exist or is not readable: " + path);
            return 1;
        }
        try {
            if (java.nio.file.Files.size(path) == 0L) {
                problems.accept(field, value, "File is empty: " + path);
                return 1;
            }
        }
        catch (java.io.IOException e) {
            problems.accept(field, value, "Failed to read file: " + path + " (" + e.getMessage() + ")");
            return 1;
        }
        return 0;
    }

    private static class SystemTablesPredicate implements TableFilter {
        protected static final List<String> SYSTEM_SCHEMAS = Arrays.asList(
                "pg_catalog", "information_schema", "crdb_internal", "pg_extension");
        // these are tables that may be placed in the user's schema but are system tables. This typically includes modules
        // that install system tables such as the GEO module
        protected static final List<String> SYSTEM_TABLES = List.of("spatial_ref_sys");
        protected static final String TEMP_TABLE_SCHEMA_PREFIX = "pg_temp";

        @Override
        public boolean isIncluded(TableId t) {
            return t.schema() != null && !SYSTEM_SCHEMAS.contains(t.schema().toLowerCase(Locale.ROOT)) &&
                    t.table() != null && !SYSTEM_TABLES.contains(t.table().toLowerCase(Locale.ROOT)) &&
                    !t.schema().startsWith(TEMP_TABLE_SCHEMA_PREFIX);
        }
    }

    public String getSslMode() {
        return config.getString(SSL_MODE);
    }

    public String getSslRootCert() {
        return config.getString(SSL_ROOT_CERT);
    }

    public String getSslClientCert() {
        return config.getString(SSL_CLIENT_CERT);
    }

    public String getSslClientKey() {
        return config.getString(SSL_CLIENT_KEY);
    }

    public String getSslClientKeyPassword() {
        return config.getString(SSL_CLIENT_KEY_PASSWORD);
    }

    public boolean isTcpKeepAlive() {
        return config.getBoolean(TCP_KEEPALIVE);
    }

    public String getOnConnectStatements() {
        return config.getString(ON_CONNECT_STATEMENTS);
    }

    public boolean isReadOnlyConnection() {
        return config.getBoolean(READ_ONLY_CONNECTION);
    }

    public String getHostname() {
        return config.getString(HOSTNAME);
    }

    public int getPort() {
        return config.getInteger(PORT);
    }

    public String getUser() {
        return config.getString(USER);
    }

    public String getPassword() {
        return config.getString(RelationalDatabaseConnectorConfig.PASSWORD);
    }

    // Changefeed configuration getters
    public String getChangefeedResolvedInterval() {
        return config.getString(CHANGEFEED_RESOLVED_INTERVAL);
    }

    public boolean isChangefeedIncludeUpdated() {
        return config.getBoolean(CHANGEFEED_INCLUDE_UPDATED);
    }

    public boolean isChangefeedIncludeDiff() {
        return config.getBoolean(CHANGEFEED_INCLUDE_DIFF);
    }

    public boolean isChangefeedIncludeMvccTimestamp() {
        return config.getBoolean(CHANGEFEED_INCLUDE_MVCC_TIMESTAMP);
    }

    public String getChangefeedEnrichedProperties() {
        return config.getString(CHANGEFEED_ENRICHED_PROPERTIES);
    }

    /** Returns {@code true} if the changefeed events carry the {@code source} block. */
    public boolean hasEnrichedSourceProperty() {
        return hasSourceProperty(getChangefeedEnrichedProperties());
    }

    public String getChangefeedCursor() {
        return config.getString(CHANGEFEED_CURSOR);
    }

    public int getChangefeedBatchSize() {
        return config.getInteger(CHANGEFEED_BATCH_SIZE);
    }

    public long getChangefeedPollIntervalMs() {
        return config.getLong(CHANGEFEED_POLL_INTERVAL);
    }

    // Sink-related getter methods
    public String getChangefeedSinkType() {
        return config.getString(CHANGEFEED_SINK_TYPE);
    }

    /**
     * Returns {@code true} when the connector should use a CockroachDB sinkless changefeed
     * (CREATE CHANGEFEED without INTO) and stream change events directly over the SQL connection,
     * rather than pushing to an intermediate Kafka cluster and consuming it back.
     */
    public boolean isSinklessChangefeed() {
        return "sinkless".equals(getChangefeedSinkType());
    }

    public String getChangefeedSinkUri() {
        return config.getString(CHANGEFEED_SINK_URI);
    }

    public String getChangefeedSinkTopicPrefix() {
        return config.getString(CHANGEFEED_SINK_TOPIC_PREFIX);
    }

    public int getChangefeedMaxTablesPerChangefeed() {
        return config.getInteger(CHANGEFEED_MAX_TABLES_PER_CHANGEFEED);
    }

    public String getChangefeedSinkOptions() {
        return config.getString(CHANGEFEED_SINK_OPTIONS);
    }

    /**
     * The changefeed options of the {@code cockroachdb.changefeed.option.<name>} properties: option name and
     * value, in the order of the names. A property without a value has the empty string.
     */
    public Map<String, String> getChangefeedOptions() {
        return changefeedOptions(config);
    }

    /**
     * The changefeed options of the {@code cockroachdb.changefeed.option.<name>} properties of a configuration,
     * for the validation of a configuration that is not a connector configuration yet.
     */
    static Map<String, String> changefeedOptions(Configuration config) {
        return new TreeMap<>(config.subset(CHANGEFEED_OPTION_PREFIX, true).asMap());
    }

    public String getChangefeedKafkaSinkConfig() {
        return config.getString(CHANGEFEED_KAFKA_SINK_CONFIG);
    }

    // Connection-related configuration getters
    public long getConnectionTimeoutMs() {
        return config.getLong(CONNECTION_TIMEOUT_MS);
    }

    public long getConnectionRetryDelayMs() {
        return config.getLong(CONNECTION_RETRY_DELAY_MS);
    }

    public int getConnectionMaxRetries() {
        return config.getInteger(CONNECTION_MAX_RETRIES);
    }

    public String getChangefeedKafkaBootstrapServers() {
        return config.getString(CHANGEFEED_KAFKA_BOOTSTRAP_SERVERS);
    }

    public String getChangefeedKafkaConsumerGroupPrefix() {
        return config.getString(CHANGEFEED_KAFKA_CONSUMER_GROUP_PREFIX);
    }

    public long getChangefeedKafkaPollTimeoutMs() {
        return config.getLong(CHANGEFEED_KAFKA_POLL_TIMEOUT_MS);
    }

    public String getChangefeedKafkaAutoOffsetReset() {
        return config.getString(CHANGEFEED_KAFKA_AUTO_OFFSET_RESET);
    }

    public boolean isChangefeedKafkaConsumerOffsetCommitEnabled() {
        return config.getBoolean(CHANGEFEED_KAFKA_CONSUMER_OFFSET_COMMIT_ENABLED);
    }

    public String getChangefeedSinkTlsCaCertFile() {
        return config.getString(CHANGEFEED_SINK_TLS_CA_CERT_FILE);
    }

    public String getChangefeedSinkTlsClientCertFile() {
        return config.getString(CHANGEFEED_SINK_TLS_CLIENT_CERT_FILE);
    }

    public String getChangefeedSinkTlsClientKeyFile() {
        return config.getString(CHANGEFEED_SINK_TLS_CLIENT_KEY_FILE);
    }

    public boolean isChangefeedSinkTlsEnabled() {
        return getChangefeedSinkTlsCaCertFile() != null
                || getChangefeedSinkTlsClientCertFile() != null
                || getChangefeedSinkTlsClientKeyFile() != null;
    }

    /**
     * Returns the CockroachDB changefeed {@code initial_scan} option value
     * based on the configured snapshot mode and whether a prior offset exists.
     *
     * @param hasPriorOffset true if a stored offset exists from a previous run
     * @return the initial_scan value ("yes", "no", "only"), or null if no
     *         initial_scan option should be set (let CockroachDB use its default)
     */
    public String getInitialScanForSnapshotMode(boolean hasPriorOffset) {
        switch (snapshotMode) {
            case ALWAYS:
                return "yes";
            case INITIAL:
            case WHEN_NEEDED:
                return hasPriorOffset ? "no" : "yes";
            case NO_DATA:
            case NEVER:
                return "no";
            case INITIAL_ONLY:
                return "only";
            case CONFIGURATION_BASED:
            case CUSTOM:
                return null;
            default:
                return hasPriorOffset ? "no" : "yes";
        }
    }
}
