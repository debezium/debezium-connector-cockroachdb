/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.DebeziumException;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.SnapshotRecord;
import io.debezium.connector.cockroachdb.connection.CockroachDBConnection;
import io.debezium.connector.cockroachdb.serialization.ChangefeedJsonMapper;
import io.debezium.data.Envelope;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.monitor.OffsetActivityMonitor;
import io.debezium.pipeline.monitor.OffsetActivityMonitorService;
import io.debezium.pipeline.source.snapshot.incremental.IncrementalSnapshotChangeEventSource;
import io.debezium.pipeline.source.spi.SnapshotProgressListener;
import io.debezium.pipeline.source.spi.StreamingChangeEventSource;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.util.Clock;
import io.debezium.util.Metronome;

/**
 * Streaming change event source for CockroachDB using native sink changefeeds.
 *
 * <p>Creates a single multi-table changefeed that writes to an external system
 * (Kafka by default), consumes events from all per-table topics in a single
 * KafkaConsumer, routes each event to the correct {@link TableId} based on the
 * Kafka topic name, and dispatches events through Debezium's {@link EventDispatcher}
 * pipeline.</p>
 *
 * <p>By default all configured tables are captured by a single multi-table changefeed, which
 * keeps the connector to one changefeed job (CockroachDB recommends keeping the number of
 * changefeed jobs per cluster modest). For large table counts,
 * {@code cockroachdb.changefeed.max.tables.per.changefeed} splits the tables across several
 * changefeeds to avoid CockroachDB's per-table performance coupling.</p>
 *
 * @author Virag Tripathi
 */
public class CockroachDBStreamingChangeEventSource implements StreamingChangeEventSource<CockroachDBPartition, CockroachDBOffsetContext> {

    private static final Logger LOGGER = LoggerFactory.getLogger(CockroachDBStreamingChangeEventSource.class);

    /** The largest wall time, in nanoseconds, that the time of an event can hold. */
    private static final BigDecimal MAX_WALL_TIME_NANOS = BigDecimal.valueOf(Long.MAX_VALUE);

    private static final String CHANGEFEED_OPTION_NAME = "[A-Za-z_][A-Za-z0-9_]*";

    /**
     * The changefeed options that are reserved for the connector, with what to use in their place: the
     * options that it writes itself, and the ones that would change what it relies on. A
     * {@code cockroachdb.changefeed.option.<name>} property for one of them is refused.
     */
    private static final Map<String, String> OPTIONS_RESERVED_FOR_THE_CONNECTOR = Map.ofEntries(
            Map.entry("envelope", "The connector reads the enriched envelope only."),
            Map.entry("format", "The connector reads JSON only."),
            Map.entry("full_table_name", "The connector names the topics of the changefeed."),
            Map.entry("enriched_properties", "Use " + CockroachDBConnectorConfig.CHANGEFEED_ENRICHED_PROPERTIES.name() + "."),
            Map.entry("updated", "Use " + CockroachDBConnectorConfig.CHANGEFEED_INCLUDE_UPDATED.name() + "."),
            Map.entry("diff", "Use " + CockroachDBConnectorConfig.CHANGEFEED_INCLUDE_DIFF.name() + "."),
            Map.entry("mvcc_timestamp", "Use " + CockroachDBConnectorConfig.CHANGEFEED_INCLUDE_MVCC_TIMESTAMP.name() + "."),
            Map.entry("resolved", "Use " + CockroachDBConnectorConfig.CHANGEFEED_RESOLVED_INTERVAL.name() + "."),
            Map.entry("cursor", "Use " + CockroachDBConnectorConfig.CHANGEFEED_CURSOR.name() + "."),
            Map.entry("initial_scan", "Use " + CockroachDBConnectorConfig.SNAPSHOT_MODE.name() + "."),
            Map.entry("initial_scan_only", "Use " + CockroachDBConnectorConfig.SNAPSHOT_MODE.name() + "."),
            Map.entry("no_initial_scan", "Use " + CockroachDBConnectorConfig.SNAPSHOT_MODE.name() + "."),
            Map.entry("kafka_sink_config", "Use " + CockroachDBConnectorConfig.CHANGEFEED_KAFKA_SINK_CONFIG.name() + "."));

    /**
     * With this changefeed option CockroachDB sends one event per column family for a table that has more
     * than one, and an event carries the columns of that family only. The connector reads every event as a
     * complete row, so it does not pass the option on.
     */
    private static final String SPLIT_COLUMN_FAMILIES = "split_column_families";

    private static final String NO_CHANGEFEED_PER_COLUMN_FAMILY = "The connector cannot read a changefeed that is split by "
            + "column family, so it cannot capture a table with more than one column family.";

    /**
     * Part of the error with which CockroachDB rejects a changefeed for a table with more than one column
     * family, in lower case. CockroachDB reports the error without a specific SQLSTATE.
     */
    static final String MULTIPLE_COLUMN_FAMILIES_TEXT = "multiple column families";

    /**
     * Part of the error with which CockroachDB ends a changefeed when one of its tables gets a second column
     * family, in lower case. A changefeed that starts again at the stored cursor ends with it as well.
     */
    static final String COLUMN_FAMILY_ADDED_TEXT = "cannot now target a table with";

    /** What the operator can do when CockroachDB rejects or ends a changefeed because of the column families of a table. */
    private static final String COLUMN_FAMILY_HINT = NO_CHANGEFEED_PER_COLUMN_FAMILY + " Remove the table from the tables that "
            + "the connector captures.";

    private static final int MAX_DEDUP_CACHE_SIZE = 10_000;

    private final CockroachDBConnectorConfig config;
    /** The sink URI as the last statement carried it: the configured one and the parameters that the connector adds. */
    private volatile String sinkUriOfTheStatement;
    /** The list of {@code cockroachdb.changefeed.sink.options}, as it goes into a statement. */
    private final String changefeedSinkOptions;
    /** The options of the {@code cockroachdb.changefeed.option.<name>} properties, as they go into a statement. */
    private final List<String> changefeedOptionProperties;
    private final EventDispatcher<CockroachDBPartition, TableId> dispatcher;
    private final CockroachDBSchema schema;
    private final Clock clock;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final ObjectMapper objectMapper = ChangefeedJsonMapper.create();

    /**
     * The identifier of the event that was dispatched last for a row, for the
     * {@link #MAX_DEDUP_CACHE_SIZE} rows that were looked up most recently (see {@link #isCopyOfLastEvent}).
     * A bounded LRU cache, to prevent unbounded memory growth.
     */
    private final Map<String, String> lastEventOfRow = Collections.synchronizedMap(
            new LinkedHashMap<>(MAX_DEDUP_CACHE_SIZE, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, String> eldest) {
                    return size() > MAX_DEDUP_CACHE_SIZE;
                }
            });

    /**
     * Maps Kafka topic names to their corresponding {@link TableId} for routing
     * events consumed from the multi-table changefeed.
     */
    private final Map<String, TableId> topicToTableMap = new HashMap<>();

    /**
     * The fields that the events of a table carry as {@code null} and that the table definition does not have
     * (see {@link #nullFieldsWithoutColumn}).
     */
    private final Map<TableId, Set<String>> fieldsWithoutColumn = new ConcurrentHashMap<>();

    /** The differences of older events from the table definition that the log has a line for. */
    private final Set<String> reportedDifferencesOfOlderEvents = ConcurrentHashMap.newKeySet();

    /**
     * For how long after a read of a table definition the connector does not read it again for the events
     * that are older than it (see {@link #definitionFor}).
     */
    static final long DEFINITION_READ_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(10);

    /**
     * How long before the table definition was read a changefeed must have processed an event that has no
     * {@code updated} timestamp for the event to count as older than the definition. The processing time is
     * the clock of the node that emitted the event, and the time of the read is the clock of the node that
     * answered it. CockroachDB keeps the clocks of its nodes within its {@code --max-offset} of each other,
     * which is 500 ms unless a cluster is started with another value.
     */
    static final long PROCESSING_TIME_MARGIN_NANOS = TimeUnit.SECONDS.toNanos(5);

    /**
     * The processing time of an event is a number of nanoseconds since 1970. A smaller number than this one,
     * which is in the year 2001, is no such time.
     */
    private static final long EARLIEST_PROCESSING_TIME_NANOS = 1_000_000_000_000_000_000L;

    /**
     * Tracks whether the changefeed is still performing an initial scan.
     * Set to true when a changefeed is created with {@code initial_scan='yes'}
     * and cleared when the first resolved timestamp is received, which signals
     * that the initial scan phase has completed.
     */
    private volatile boolean initialScanInProgress = false;

    /** The SQLSTATE with which CockroachDB rejects a statement that the user has no privilege for. */
    private static final String INSUFFICIENT_PRIVILEGE = "42501";

    /**
     * The SQLSTATEs with which CockroachDB answers a statement that names a table that does not exist:
     * the table itself is unknown (42P01), or its schema (3F000), or its database (3D000).
     */
    private static final Set<String> UNDEFINED_TABLE = Set.of("42P01", "3F000", "3D000");

    /** The form in which the session of a sinkless changefeed returns the key and the value of an event. */
    private static final String SINKLESS_BYTES_FORM = "SET bytea_output = 'hex'";

    /** The changefeed option that says what a changefeed sends for a virtual computed column. */
    private static final String VIRTUAL_COLUMNS = "virtual_columns";

    /**
     * The value of {@link #VIRTUAL_COLUMNS} with which a changefeed sends such a column as {@code null}.
     * CockroachDB accepts the value in lower case only.
     */
    private static final String VIRTUAL_COLUMNS_NULL = "null";

    private static final String NO_VALUE_FOR_VIRTUAL_KEY_COLUMN = "With this option CockroachDB sets a virtual computed column to "
            + "null in the row and leaves it out of the message key, so an event has no value for such a column. By default "
            + "a changefeed leaves the column out of the row, and the message key has its value.";

    /** Goes with the advice to add the source block to a changefeed: the statement must not take another block away. */
    private static final String KEEP_ENRICHED_PROPERTIES = "ALTER CHANGEFEED replaces the value of enriched_properties, so name the "
            + "properties that the changefeed sends already together with source, for example enriched_properties = 'schema,source'.";

    /**
     * The cursor of the changefeed that covers a table, for the changefeeds whose cursor is known. An
     * initial scan reads the tables as of the cursor (see {@link #isScanRow}).
     */
    private final Map<TableId, BigDecimal> scanTimestamps = new HashMap<>();

    /** The resolved timestamps that the topics of the tables delivered since the changefeeds were last set up. */
    private ResolvedTimestamps resolvedTimestamps = new ResolvedTimestamps(List.of());

    /**
     * The tables whose changefeed started with an initial scan while the connector is in no scan phase,
     * for example a table that was created after the stored cursor. Until the first resolved timestamp of
     * such a table, its creates that carry no timestamp count as rows of the scan (see {@link #isScanRow}).
     * The events of the other tables are not affected.
     */
    private final Set<TableId> tablesInScan = new HashSet<>();

    /**
     * Set while the statement of a changefeed is built that starts with an initial scan whatever the
     * snapshot mode says (see {@link #createScanningChangefeed}).
     */
    private boolean scansRegardlessOfSnapshotMode;

    /**
     * Whether the cursors of the running changefeeds were read since the changefeeds were last set up.
     * They are read once, when the first table is found to have a running changefeed.
     */
    private boolean reusedCursorsRecorded;

    /**
     * Whether the changefeed that covers a table began with an initial scan, for the changefeeds whose
     * cursor is known (see {@link #scanTimestamps}): the connector created the changefeed in this run, or
     * the description of its job says it (see {@link #scanAtStartOf}).
     */
    private final Map<TableId, ScanAtStart> scansAtStart = new HashMap<>();

    /** The tables whose changefeed the connector created in this run, as opposed to one that it found running. */
    private final Set<TableId> tablesWithNewChangefeed = new HashSet<>();

    /**
     * How often an initial_only run in kafka mode asks CockroachDB whether its changefeed jobs have
     * finished the scan.
     */
    private static final long INITIAL_ONLY_JOB_CHECK_INTERVAL_MS = 1000;

    /** Changefeed job statuses that end an initial_only run with an error. */
    private static final Set<String> FAILED_CHANGEFEED_JOB_STATUSES = Set.of("failed", "canceled", "cancel-requested", "reverting", "revert-failed");

    /** How often an initial_only run logs the changefeed jobs it is still waiting for. */
    private static final long INITIAL_ONLY_WAIT_LOG_INTERVAL_MS = 30_000;

    /**
     * The changefeed jobs that this run created or reused in kafka mode, with their tables. An
     * initial_only run waits for them to succeed. The other modes check that they keep running (see
     * {@link #checkChangefeedJobs}).
     */
    private final Map<Long, List<TableId>> changefeedJobs = new LinkedHashMap<>();

    /** How often the connector asks CockroachDB while it streams whether its changefeed jobs still run. */
    private static final long CHANGEFEED_JOB_CHECK_INTERVAL_MS = 30_000;

    /**
     * How soon after the start the connector asks for the first time. A changefeed that cannot start, for
     * example at a cursor that is older than the garbage collection threshold, fails within seconds.
     */
    private static final long FIRST_CHANGEFEED_JOB_CHECK_DELAY_MS = 5_000;

    /**
     * How long the connector waits for the answer to the job status query. The query runs on the thread
     * that reads the intermediate topics. Without a limit, a connection whose other end is gone without
     * notice would hold that thread until the TCP timeout.
     */
    static final int CHANGEFEED_JOB_QUERY_TIMEOUT_MS = 60_000;

    private long nextChangefeedJobCheck;

    /** The changefeed jobs that were paused at the last check, so that each pause is reported once. */
    private final Set<Long> pausedChangefeedJobs = new HashSet<>();

    /**
     * The changefeed jobs that the connector created with a new initial scan in place of a job that had
     * failed at its cursor. When such a job fails in the same way, no further scan is started.
     */
    private final Set<Long> replacementChangefeedJobs = new HashSet<>();

    /**
     * How often, and at which interval, a start waits for a changefeed job whose cancellation was
     * requested. Such a job keeps writing until CockroachDB carries the cancellation out, which takes
     * seconds.
     */
    private static final int CANCELLATION_WAIT_ATTEMPTS = 60;
    long cancellationWaitIntervalMs = 1_000;
    /**
     * In initial_only mode the latest changefeed event is held back, so the final event of the scan can
     * carry the completed snapshot in its offset (see {@link #completeInitialOnlySnapshot}).
     */
    private PendingChangefeedEvent pendingInitialOnlyEvent;
    /** End offsets of the intermediate topics, taken once the initial_only changefeed jobs succeeded. */
    private Map<TopicPartition, Long> initialOnlyEndOffsets;
    private long nextInitialOnlyJobCheck;
    private long nextInitialOnlyWaitLog;

    /**
     * Partition instance from {@link #execute}, stored for heartbeat dispatch
     * in the consumer loop and resolved-timestamp handler.
     */
    private CockroachDBPartition currentPartition;

    /**
     * Connection to CockroachDB, kept alive during streaming for schema
     * refresh queries when DDL changes are detected.
     */
    private CockroachDBConnection schemaRefreshConnection;

    private volatile CockroachDBOffsetContext currentOffsetContext;

    private final OffsetActivityMonitorService offsetActivityMonitorService;
    private OffsetActivityMonitor<CockroachDBPartition, CockroachDBOffsetContext> offsetActivityMonitor;

    /**
     * Drives the JMX snapshot metrics (SnapshotRunning/SnapshotCompleted) for the changefeed
     * initial scan. May be null when the connector is constructed without a snapshot phase.
     */
    private final SnapshotProgressListener<CockroachDBPartition> snapshotProgressListener;

    public CockroachDBStreamingChangeEventSource(
                                                 CockroachDBConnectorConfig config,
                                                 EventDispatcher<CockroachDBPartition, TableId> dispatcher,
                                                 CockroachDBSchema schema,
                                                 Clock clock,
                                                 SnapshotProgressListener<CockroachDBPartition> snapshotProgressListener) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.changefeedSinkOptions = sinkOptionsOfTheChangefeed(config.getChangefeedSinkOptions());
        // Checked when the task starts and not when a statement is built: a changefeed that exists already
        // is reused as it is, so a property that cannot be used would go unnoticed until the connector has
        // to create a changefeed.
        this.changefeedOptionProperties = changefeedOptionProperties(config.getChangefeedOptions());
        this.dispatcher = dispatcher;
        this.schema = schema;
        this.clock = clock;
        this.snapshotProgressListener = snapshotProgressListener;
        this.offsetActivityMonitorService = OffsetActivityMonitorService.lookup(config.getServiceRegistry());
    }

    @Override
    public void init(CockroachDBOffsetContext offsetContext) throws InterruptedException {
        this.currentOffsetContext = offsetContext;
    }

    @Override
    public void execute(ChangeEventSourceContext context, CockroachDBPartition partition,
                        CockroachDBOffsetContext offsetContext)
            throws InterruptedException {
        Objects.requireNonNull(context, "context must not be null");
        Objects.requireNonNull(partition, "partition must not be null");
        Objects.requireNonNull(offsetContext, "offsetContext must not be null");
        Objects.requireNonNull(dispatcher, "dispatcher must not be null");
        Objects.requireNonNull(schema, "schema must not be null");
        Objects.requireNonNull(clock, "clock must not be null");

        this.currentOffsetContext = offsetContext;

        LOGGER.info("Starting CockroachDB streaming from cursor '{}', sink type '{}', heartbeat={}ms",
                offsetContext.getCursor(), config.getChangefeedSinkType(),
                config.getHeartbeatInterval().toMillis());
        running.set(true);
        this.currentPartition = partition;

        try (CockroachDBConnection connection = new CockroachDBConnection(config)) {
            connection.connect();
            connection.checkRangefeedEnabled();
            this.schemaRefreshConnection = connection;
            LOGGER.debug("Connected to CockroachDB at {}:{}, database={}",
                    config.getHostname(), config.getPort(), config.getDatabaseName());

            List<TableId> tables = schema.getDiscoveredTables();
            if (tables.isEmpty()) {
                LOGGER.warn("No tables found to monitor -- check table filters and permissions");
                return;
            }

            LOGGER.info("Monitoring {} table(s): {}", tables.size(), tables);

            String cursor = offsetContext.getCursor();
            boolean hasPriorOffset = cursor != null && !cursor.isEmpty()
                    && !CockroachDBOffsetContext.CURSOR_INITIAL.equals(cursor)
                    && !CockroachDBOffsetContext.CURSOR_NOW.equals(cursor);
            LOGGER.info("Snapshot mode: {}, hasPriorOffset: {}, cursor: '{}'",
                    config.getSnapshotMode().getValue(), hasPriorOffset, cursor);

            // Like initial_only in the other connectors: once the snapshot has completed, a restart
            // neither scans again nor streams (debezium/dbz#2966).
            if (isInitialOnly() && offsetContext.isSnapshotCompleted()) {
                LOGGER.info("snapshot.mode=initial_only and the initial snapshot already completed, so no changefeed is created");
                return;
            }

            // Build topic-to-table mapping for all tables
            topicToTableMap.clear();
            topicToTableMap.putAll(topicsOf(tables));

            // Create a single multi-table changefeed (if not already running). For sinkless mode
            // this is a no-op; the changefeed is created and streamed during consumption.
            createChangefeeds(connection, tables, offsetContext, hasPriorOffset);

            // A sinkless query can discover that a saved cursor is stale only when executeQuery is
            // called. Its snapshot lifecycle is therefore initialized in consumeSinkless, after a
            // possible when_needed fallback has selected the actual initial_scan mode.
            if (!config.isSinklessChangefeed()) {
                initializeSnapshotLifecycle(tables, offsetContext);
            }

            // Consume events: from the intermediate Kafka topics (kafka mode) or directly from a
            // sinkless changefeed streamed over SQL (sinkless mode).
            consumeChangefeedEvents(tables, offsetContext, context, hasPriorOffset);
        }
        catch (SQLException raw) {
            final SQLException e = withoutSinkUri(raw);
            // CockroachDB is the authority on changefeed options (sink URI, enriched_properties,
            // privileges, and so on). Surface its message directly so an invalid value or a
            // permission problem is visible in the task status without digging into the cause chain.
            LOGGER.error("Error in CockroachDB streaming", e);
            final SQLException failure = withColumnFamilyHint(e);
            throw new RuntimeException("Failed to stream changes from CockroachDB: " + failure.getMessage(), failure);
        }
        finally {
            if (this.schemaRefreshConnection != null) {
                try {
                    this.schemaRefreshConnection.close();
                }
                catch (Exception e) {
                    LOGGER.debug("Closing the schema refresh connection failed: {}", e.getMessage());
                }
            }
            this.schemaRefreshConnection = null;
            running.set(false);
            LOGGER.info("Stopped CockroachDB streaming change event source");
        }
    }

    /**
     * Creates a single multi-table changefeed covering all configured tables.
     * If a changefeed already exists for any of the tables, creation is skipped.
     */
    /**
     * Above this many tables in a single changefeed, the connector logs a recommendation to split
     * the feed (see {@code cockroachdb.changefeed.max.tables.per.changefeed}). This is a connector
     * heuristic to surface CockroachDB's coupling guidance, not a hard CockroachDB limit.
     */
    static final int SINGLE_CHANGEFEED_TABLE_WARN_THRESHOLD = 100;

    /**
     * Creates the changefeed(s) covering all configured tables. By default all tables go into a
     * single changefeed; when {@code cockroachdb.changefeed.max.tables.per.changefeed} is positive,
     * the tables are split into multiple changefeeds of at most that size to avoid CockroachDB's
     * per-table performance coupling. Tables that a running changefeed of this connector covers
     * already are left to it (for idempotent restarts and reuse of a pre-provisioned feed); the
     * other tables of a group get a changefeed.
     */
    void createChangefeeds(
                           CockroachDBConnection connection,
                           List<TableId> tables,
                           CockroachDBOffsetContext offsetContext,
                           boolean hasPriorOffset)
            throws SQLException, InterruptedException {

        checkVirtualKeyColumns(tables);
        scanTimestamps.clear();
        tablesInScan.clear();
        scansAtStart.clear();
        tablesWithNewChangefeed.clear();
        resolvedTimestamps = new ResolvedTimestamps(tables);
        // What every table has reached is known again once each of them has delivered a resolved timestamp.
        offsetContext.setResolvedTimestamp(null);
        reusedCursorsRecorded = false;
        if (config.isSinklessChangefeed()) {
            // A sinkless changefeed is created and streamed in a single executeQuery during
            // consumption (see consumeSinkless), so there is nothing to pre-create here.
            initialScanInProgress = isInitialScan(config.getInitialScanForSnapshotMode(hasPriorOffset));
            checkThatSinklessTablesExistedAt(connection, tables, offsetContext.getCursor(), hasPriorOffset);
            return;
        }

        if (!config.hasEnrichedSourceProperty()) {
            LOGGER.warn("cockroachdb.changefeed.enriched.properties is '{}', without 'source'. The changefeed events then "
                    + "have no source block, which is where the connector reads the timestamp of an event. Without it the "
                    + "connector cannot tell the rows of an initial scan from the rows that are inserted during the scan, "
                    + "and it cannot recognize an event that CockroachDB delivers more than once.",
                    config.getChangefeedEnrichedProperties());
        }

        changefeedJobs.clear();
        pausedChangefeedJobs.clear();
        replacementChangefeedJobs.clear();
        nextChangefeedJobCheck = 0;
        int maxPerChangefeed = config.getChangefeedMaxTablesPerChangefeed();
        List<List<TableId>> groups = partitionTables(tables, maxPerChangefeed);

        if (maxPerChangefeed <= 0 && tables.size() >= SINGLE_CHANGEFEED_TABLE_WARN_THRESHOLD) {
            LOGGER.warn("Capturing {} tables in a single changefeed. CockroachDB's performance can become coupled "
                    + "across many tables in one changefeed. Consider setting "
                    + "cockroachdb.changefeed.max.tables.per.changefeed to split them into multiple changefeeds, "
                    + "or run multiple connector instances each capturing a related subset of tables.", tables.size());
        }

        if (groups.size() > 1) {
            LOGGER.info("Splitting {} table(s) into {} changefeed(s) (max {} tables each)",
                    tables.size(), groups.size(), maxPerChangefeed);
        }

        // The jobs are listed once, and every table is checked before a changefeed is created. The running
        // changefeeds do not have to cover all tables, for example after a table was added to
        // table.include.list: a table that no running changefeed covers gets one.
        final List<Job> jobs = jobsWithoutPendingCancellation(connection);
        final Set<String> checkedJobs = new HashSet<>();
        final List<TableId> uncovered = new ArrayList<>();
        for (TableId table : tables) {
            if (!hasReusableChangefeed(jobs, table, tables, checkedJobs)) {
                uncovered.add(table);
            }
        }
        if (!uncovered.isEmpty() && uncovered.size() < tables.size()) {
            LOGGER.info("Running changefeeds cover only some of the captured tables. Creating a changefeed for the table(s) "
                    + "that none covers: {}", uncovered);
        }

        boolean scanStarted = false;
        for (List<TableId> group : groups) {
            final List<TableId> missing = new ArrayList<>(group);
            missing.retainAll(uncovered);
            if (missing.isEmpty()) {
                LOGGER.info("Changefeed already running for table(s) {}, skipping creation", group);
                continue;
            }

            LOGGER.info("Creating changefeed for {} table(s)", missing.size());

            try (Statement stmt = connection.connection().createStatement()) {
                scanStarted |= createChangefeedFor(stmt, missing, offsetContext, hasPriorOffset);
            }
        }
        // The scan of a changefeed that started later than the stored cursor can still be running, also when
        // an earlier run created the changefeed.
        tablesInScan.addAll(rememberStartsLaterThan(offsetContext.getCursor(), offsetContext));

        String initialScan = config.getInitialScanForSnapshotMode(hasPriorOffset);
        initialScanInProgress = scanStarted || isInitialScan(initialScan);
        if (initialScanInProgress) {
            LOGGER.info("Initial scan in progress (snapshot.mode={})",
                    config.getSnapshotMode().getValue());
        }
    }

    /**
     * Puts into the offsets where a new changefeed starts for every table whose changefeed is ahead of the
     * given cursor. A changefeed that has to be created again for such a table, while the stored cursor
     * is still behind that point, starts there (see {@link #createChangefeedFor}). The stored cursor is
     * no good start for it: CockroachDB can reject it because the table or the privilege of the user on
     * it is newer, and it can be much older than what the table needs.
     * <p>The point is how far the table has come: the latest resolved timestamp that the connector has
     * read from the topic of the table in this run. A changefeed that takes the place of the one of the
     * table can start there without a scan, because all earlier events of the table are in the topic. A
     * resolved timestamp from before the start of the changefeed of the table is one of an earlier
     * changefeed and does not count. A table that has delivered none since the start of its changefeed has
     * that start as its point, together with whether the changefeed began with an initial scan. The
     * connector knows the start of a changefeed that it created in this run, and the one in the
     * description of a job that it found running. At a restart, the run that created a changefeed can
     * have ended before a record carried the start into the offsets, which is why the starts of the
     * changefeeds that are found running count as well.
     * <p>The connector calls this with the stored cursor when the changefeeds are set up and when it
     * replaces a failed changefeed while it streams, and with the new cursor when the cursor moves back.
     * <p>The description of a job does not always tell whether its changefeed began with an initial scan:
     * {@code ALTER CHANGEFEED} removes the option, and a changefeed that an operator created can have
     * none. Then a start that the offsets hold for the same cursor tells it. Without one, the connector
     * assumes a scan: a changefeed that scans again delivers rows a second time, and one that leaves out
     * a scan that was not through loses rows.
     *
     * @return the tables whose changefeed is ahead of the cursor, began with an initial scan, and has
     *         delivered no resolved timestamp since
     */
    private List<TableId> rememberStartsLaterThan(String cursor, CockroachDBOffsetContext offsetContext) {
        final List<TableId> scanned = new ArrayList<>();
        final BigDecimal limit = isTimestampCursor(cursor) ? parseDecimalTimestamp(cursor) : null;
        if (limit == null || isInitialOnly()) {
            return scanned;
        }
        final Map<TableId, BigDecimal> reached = resolvedTimestamps.latest();
        final Set<TableId> tables = new HashSet<>(scanTimestamps.keySet());
        tables.addAll(reached.keySet());
        for (TableId table : tables) {
            final BigDecimal start = scanTimestamps.get(table);
            final BigDecimal progress = reached.get(table);
            // A resolved timestamp from before the start of the changefeed is one of an earlier changefeed.
            final boolean delivered = progress != null && (start == null || progress.compareTo(start) >= 0);
            final BigDecimal point = delivered ? progress : start;
            if (point.compareTo(limit) <= 0) {
                continue;
            }
            final String topic = buildTopicName(table);
            final CockroachDBOffsetContext.ChangefeedStart stored = offsetContext.getChangefeedStart(topic);
            final BigDecimal storedPoint = stored == null ? null : parseDecimalTimestamp(stored.cursor());
            if (storedPoint != null && storedPoint.compareTo(point) > 0 && !stored.scans()) {
                // An earlier run has read further in the topic of the table than this one has so far.
                continue;
            }
            final boolean samePoint = storedPoint != null && storedPoint.compareTo(point) == 0;
            final ScanAtStart known = scansAtStart.getOrDefault(table, ScanAtStart.UNKNOWN);
            final boolean scans;
            if (delivered) {
                scans = false;
            }
            else if (tablesWithNewChangefeed.contains(table)) {
                scans = known == ScanAtStart.YES;
            }
            else if (samePoint) {
                // The changefeed was found running. The offsets know more about it than its description: the
                // scan can be through by now, and ALTER CHANGEFEED can have removed the option.
                scans = stored.scans();
            }
            else {
                scans = known != ScanAtStart.NO;
            }
            if (!samePoint || stored.scans() != scans) {
                offsetContext.setChangefeedStart(topic, point.toPlainString(), scans);
            }
            if (scans) {
                scanned.add(table);
            }
        }
        return scanned;
    }

    /** Remembers whether the changefeed that this run has created for the tables began with an initial scan. */
    private void recordScanAtStart(List<TableId> tables, boolean scans) {
        tables.forEach(table -> scansAtStart.put(table, scans ? ScanAtStart.YES : ScanAtStart.NO));
        tablesWithNewChangefeed.addAll(tables);
    }

    /**
     * Creates the changefeed for tables that no running changefeed covers.
     * <p>After a restart the changefeed starts at the stored cursor. CockroachDB does not accept that
     * cursor for every table:
     * <ul>
     * <li>It rejects the cursor for a table that was created after it, which happens when a table is
     * created and added to {@code table.include.list} while the connector is stopped. All rows of such a
     * table were written after the cursor, so its changefeed starts with an initial scan, in every
     * snapshot mode: the scan returns what a changefeed from the cursor would have emitted for the
     * table.</li>
     * <li>It checks the privilege of the user as of the cursor, so it rejects the cursor for a table on
     * which the user got the CHANGEFEED privilege later (see {@link #createChangefeedForAddedTables}).</li>
     * </ul>
     * The offsets keep where a new changefeed starts for a table whose changefeed is ahead of the
     * stored cursor, until the cursor has reached that point (see {@link #rememberStartsLaterThan}). A
     * table with such a point gets its changefeed there (see {@link #createChangefeedWhereTheOffsetsSay}).
     * The tables that the connector captured before get a changefeed of their own at the stored cursor,
     * so that what is new about the other tables does not keep them from resuming.
     *
     * @return {@code true} if the invalid-cursor recovery of {@code snapshot.mode=when_needed} started an
     *         initial scan although the snapshot mode resumes at the stored cursor
     */
    private boolean createChangefeedFor(Statement stmt, List<TableId> tables, CockroachDBOffsetContext offsetContext, boolean hasPriorOffset)
            throws SQLException {
        final String cursor = offsetContext.getCursor();
        if (!hasPriorOffset || !isTimestampCursor(cursor)) {
            final boolean scanStarted = executeSinkChangefeed(stmt, tables, cursor, hasPriorOffset);
            LOGGER.info("Created changefeed for tables: {}", tables);
            return scanStarted;
        }

        final Map<CockroachDBOffsetContext.ChangefeedStart, List<TableId>> withAPoint = new LinkedHashMap<>();
        final List<TableId> startingAtTheCursor = new ArrayList<>();
        for (TableId table : tables) {
            final CockroachDBOffsetContext.ChangefeedStart start = offsetContext.getChangefeedStart(buildTopicName(table));
            if (start != null) {
                withAPoint.computeIfAbsent(start, key -> new ArrayList<>()).add(table);
            }
            else {
                startingAtTheCursor.add(table);
            }
        }
        final List<TableId> created = tablesCreatedAfter(stmt, startingAtTheCursor, cursor);
        final List<TableId> capturedBefore = new ArrayList<>();
        final List<TableId> added = new ArrayList<>();
        for (TableId table : startingAtTheCursor) {
            if (!created.contains(table)) {
                (wasAddedSince(table, offsetContext) ? added : capturedBefore).add(table);
            }
        }

        boolean scanStarted = false;
        for (Map.Entry<CockroachDBOffsetContext.ChangefeedStart, List<TableId>> point : withAPoint.entrySet()) {
            scanStarted |= createChangefeedWhereTheOffsetsSay(stmt, point.getValue(), point.getKey(), cursor);
        }
        if (!capturedBefore.isEmpty()) {
            scanStarted |= executeSinkChangefeed(stmt, capturedBefore, cursor, true);
            LOGGER.info("Created changefeed for tables: {}", capturedBefore);
        }
        if (!added.isEmpty()) {
            scanStarted |= createChangefeedForAddedTables(stmt, added, cursor);
        }
        if (!created.isEmpty()) {
            LOGGER.warn("Table(s) {} did not exist at the stored cursor {}, so their changefeed cannot start there. All of their "
                    + "rows were written after the cursor, so the changefeed starts with an initial scan (snapshot.mode={}).",
                    created, cursor, config.getSnapshotMode().getValue());
            createScanningChangefeed(stmt, created, CockroachDBConnection.clusterTimestamp(stmt.getConnection()));
            LOGGER.info("Created changefeed for tables: {}", created);
        }
        return scanStarted;
    }

    /** Returns the error as CockroachDB sent it, without what was attached to it on its way. */
    private static String originalMessage(SQLException failure) {
        Throwable original = failure;
        while (original.getCause() instanceof SQLException) {
            original = original.getCause();
        }
        return original.getMessage();
    }

    /**
     * Returns {@code true} if the stored offsets show that the connector did not capture the table
     * before: they hold positions in intermediate topics of this connector, and none in the topic of the
     * table. Offsets without any such position do not tell which tables an earlier run captured. They
     * come from a first start with {@code cockroachdb.changefeed.cursor}, from a sinkless changefeed, or
     * from before the sink topic prefix changed, and the changes since their cursor are owed for every
     * table.
     */
    private boolean wasAddedSince(TableId table, CockroachDBOffsetContext offsetContext) {
        final Set<String> positions = offsetContext.getConsumerOffsets().keySet();
        final String topicsOfThisConnector = ChangefeedTopicName.of(resolveTopicPrefix() + config.getDatabaseName()) + ".";
        final String positionsOfTheTable = buildTopicName(table) + ":";
        return positions.stream().anyMatch(key -> key.startsWith(topicsOfThisConnector))
                && positions.stream().noneMatch(key -> key.startsWith(positionsOfTheTable));
    }

    /**
     * Creates the changefeed for tables that existed at the stored cursor and that the connector did not
     * capture before, at the stored cursor like the changefeed of the other tables.
     * <p>CockroachDB checks the privilege of the user as of the cursor. It rejects the cursor for a table
     * on which the user got the CHANGEFEED privilege later, which is the usual order when a table is added
     * for a user without the admin role: grant the privilege, add the table to
     * {@code table.include.list}, restart. The connector owes no earlier changes of such tables, so their
     * changefeed starts at the current time instead. A cursor that the configuration asks for
     * ({@code cockroachdb.changefeed.cursor}) is not replaced by another start time.
     */
    private boolean createChangefeedForAddedTables(Statement stmt, List<TableId> tables, String cursor) throws SQLException {
        try {
            final boolean scanStarted = executeSinkChangefeed(stmt, tables, cursor, true);
            LOGGER.info("Created changefeed for tables: {}", tables);
            if (!scanStarted && "no".equals(config.getInitialScanForSnapshotMode(true))) {
                LOGGER.info("The changefeed for the added table(s) {} starts at the stored cursor {} and does not scan the tables. "
                        + "An incremental snapshot captures the rows that are in the tables already.", tables, cursor);
            }
            return scanStarted;
        }
        catch (SQLException e) {
            if (!INSUFFICIENT_PRIVILEGE.equals(e.getSQLState()) || cursor.equals(config.getChangefeedCursor())) {
                throw e;
            }
            final String start = CockroachDBConnection.clusterTimestamp(stmt.getConnection());
            LOGGER.warn("CockroachDB rejected the stored cursor {} for the added table(s) {}: {}. It checks the privilege of the "
                    + "user as of the cursor, so a privilege that was granted later does not count. The connector did not "
                    + "capture these tables before, so their changefeed starts at the current time, {}. An incremental snapshot "
                    + "captures the rows that are in the tables already.", cursor, tables, originalMessage(e), start);
            // A restart before the cursor has reached this start would run into the same rejection, so the
            // offsets keep the start (see rememberStartsLaterThan).
            final boolean scanStarted = executeSinkChangefeed(stmt, tables, start, true);
            LOGGER.info("Created changefeed for tables: {}", tables);
            return scanStarted;
        }
    }

    /**
     * Creates the changefeed for tables for which the offsets hold a point that is later than the stored
     * cursor (see {@link #rememberStartsLaterThan}): how far the changefeed of the table had come, or
     * where it started if it had delivered no resolved timestamp yet. CockroachDB can reject the cursor
     * for such a table, and the table can be newer than the cursor. The new changefeed starts at that
     * point, with an initial scan as of that time if the first one began with a scan that was not
     * through. It delivers again what the first one delivered since that point, and also what happened
     * to the table after the first one ended, which a scan as of now would not show for a deleted row.
     */
    private boolean createChangefeedWhereTheOffsetsSay(Statement stmt, List<TableId> tables, CockroachDBOffsetContext.ChangefeedStart start,
                                                       String cursor)
            throws SQLException {
        LOGGER.info("The offsets hold {} as the point where a changefeed for the table(s) {} starts, and the stored cursor {} is "
                + "earlier. The new changefeed starts at that point{}.", start.cursor(), tables, cursor,
                start.scans() ? ", with an initial scan as of that time" : "");
        boolean scanStarted = false;
        if (start.scans()) {
            createScanningChangefeed(stmt, tables, start.cursor());
        }
        else {
            scanStarted = executeSinkChangefeed(stmt, tables, start.cursor(), true);
        }
        LOGGER.info("Created changefeed for tables: {}", tables);
        return scanStarted;
    }

    /**
     * Creates a changefeed that starts with an initial scan, whatever the snapshot mode says: for tables
     * that have no history at the stored cursor, or whose history CockroachDB no longer has. The scan
     * reads the tables as of the given cursor.
     * <p>The scan is no scan phase of the connector, which would turn the creates of all tables into
     * reads. The rows of the scan carry the timestamp of the scan (see {@link #isScanRow}).
     */
    private void createScanningChangefeed(Statement stmt, List<TableId> tables, String scanCursor) throws SQLException {
        final String query;
        scansRegardlessOfSnapshotMode = true;
        try {
            query = buildSinkChangefeedQuery(tables, scanCursor, false);
        }
        finally {
            scansRegardlessOfSnapshotMode = false;
        }
        if (LOGGER.isDebugEnabled()) {
            LOGGER.debug("Changefeed query: {}", withoutSinkUri(query));
        }
        executeSinkStatement(stmt, query);
        recordCreatedJobId(stmt, tables);
        recordScanTimestamp(tables, scanCursor);
        recordScanAtStart(tables, true);
        if (!isInitialOnly()) {
            tablesInScan.addAll(tables);
        }
    }

    /**
     * A sinkless changefeed starts all tables with one statement, at one cursor. CockroachDB rejects the
     * stored cursor when one of the tables was created after it, and a restart runs into the same
     * rejection again, because the cursor moves only while the connector streams. So the task stops and
     * says what to do. With {@code snapshot.mode=when_needed} the rejection starts a new initial scan
     * instead (see {@link #executeSinklessChangefeed}).
     */
    private void checkThatSinklessTablesExistedAt(CockroachDBConnection connection, List<TableId> tables, String cursor, boolean hasPriorOffset)
            throws SQLException {
        if (!hasPriorOffset || !isTimestampCursor(cursor) || config.getSnapshotMode() == CockroachDBConnectorConfig.SnapshotMode.WHEN_NEEDED) {
            return;
        }
        final List<TableId> created;
        try (Statement stmt = connection.connection().createStatement()) {
            created = tablesCreatedAfter(stmt, tables, cursor);
        }
        if (!created.isEmpty()) {
            throw new DebeziumException("Table(s) " + created + " did not exist at the stored cursor " + cursor + ". A sinkless "
                    + "changefeed starts all tables at one cursor, so it cannot capture these tables yet. Exclude them, start the "
                    + "connector so that it stores a later cursor, and then include them again. Or reconfigure the connector to "
                    + "use the snapshot mode when_needed, which starts again with an initial scan of all tables.");
        }
    }

    /**
     * Returns the tables that did not exist at the cursor.
     * <p>The catalog as of the cursor lists the tables that the user could see at that time. In a
     * database without CONNECT for public, that leaves out a table on which the user had no privilege
     * yet. So a table that the catalog does not list is looked up by its name as of the cursor (see
     * {@link #existedAt}). If the catalog of that time cannot be read, for example because the cursor is
     * older than the garbage collection threshold, or older than the user, no table counts as created
     * later, and CockroachDB decides about the cursor when the changefeed is created.
     */
    private List<TableId> tablesCreatedAfter(Statement stmt, List<TableId> tables, String cursor) {
        if (tables.isEmpty()) {
            return List.of();
        }
        final Set<String> listed = new HashSet<>();
        try (ResultSet rs = stmt.executeQuery("SELECT table_schema, table_name FROM information_schema.tables "
                + "AS OF SYSTEM TIME '" + sanitizeLiteral(cursor) + "'")) {
            while (rs.next()) {
                listed.add(rs.getString(1) + "." + rs.getString(2));
            }
        }
        catch (SQLException e) {
            LOGGER.info("Could not read which tables existed at the stored cursor {} ({}). Creating the changefeed at the "
                    + "cursor for all of the table(s) {}.", cursor, e.getMessage(), tables);
            return List.of();
        }
        final List<TableId> created = new ArrayList<>();
        for (TableId table : tables) {
            if (!listed.contains(table.schema() + "." + table.table()) && !existedAt(stmt, table, cursor)) {
                created.add(table);
            }
        }
        return created;
    }

    /**
     * Looks a table up by its name as of the cursor. CockroachDB answers that the table, its schema or its
     * database is unknown only if the table did not exist then. For a table that existed and that the
     * user could not read, it reports the missing privilege. Any other answer leaves the decision about
     * the cursor to CockroachDB.
     */
    private boolean existedAt(Statement stmt, TableId table, String cursor) {
        try (ResultSet rs = stmt.executeQuery("SELECT 1 FROM " + quoteTableId(table) + " AS OF SYSTEM TIME '" + sanitizeLiteral(cursor)
                + "' LIMIT 0")) {
            return true;
        }
        catch (SQLException e) {
            return e.getSQLState() == null || !UNDEFINED_TABLE.contains(e.getSQLState());
        }
    }

    /**
     * Runs a statement that contains the sink URI. An error message of CockroachDB can repeat the statement,
     * so a failure goes on with the URI masked (see {@link ChangefeedSinkUri}).
     */
    private void executeSinkStatement(Statement stmt, String query) throws SQLException {
        try {
            stmt.execute(query);
        }
        catch (SQLException e) {
            throw withoutSinkUri(e);
        }
    }

    private String withoutSinkUri(String text) {
        return ChangefeedSinkUri.redact(text, sinkUriOfTheStatement, config.getChangefeedSinkUri());
    }

    private SQLException withoutSinkUri(SQLException failure) {
        return ChangefeedSinkUri.redact(failure, sinkUriOfTheStatement, config.getChangefeedSinkUri());
    }

    /**
     * The bootstrap servers of the consumer of the connector: the property for them, or else the hosts and
     * ports of the sink URI. The rest of the URI is no part of a broker address.
     */
    static String consumerBootstrapServers(CockroachDBConnectorConfig config) {
        final String explicit = config.getChangefeedKafkaBootstrapServers();
        if (explicit != null && !explicit.trim().isEmpty()) {
            return explicit;
        }
        final String sinkUri = config.getChangefeedSinkUri();
        return sinkUri == null ? null : ChangefeedSinkUri.bootstrapServers(sinkUri);
    }

    /**
     * Executes a sink changefeed creation and, for {@code snapshot.mode=when_needed} only, retries
     * once with a new initial scan when CockroachDB specifically rejects the stored cursor.
     *
     * @return {@code true} when the invalid-cursor recovery path was used
     */
    boolean executeSinkChangefeed(Statement stmt, List<TableId> tables, String cursor, boolean hasPriorOffset)
            throws SQLException {
        final String startCursor = needsScanCursor(cursor, hasPriorOffset) ? CockroachDBConnection.clusterTimestamp(stmt.getConnection()) : cursor;
        String query = buildSinkChangefeedQuery(tables, startCursor, hasPriorOffset);
        if (LOGGER.isDebugEnabled()) {
            LOGGER.debug("Changefeed query: {}", withoutSinkUri(query));
        }
        try {
            executeSinkStatement(stmt, query);
            if (!hasPriorOffset || !isTimestampCursor(cursor)) {
                changefeedStartedWithoutCursor();
            }
            recordCreatedJobId(stmt, tables);
            recordScanTimestamp(tables, startCursor);
            recordScanAtStart(tables, isInitialScan(config.getInitialScanForSnapshotMode(hasPriorOffset)));
            return false;
        }
        catch (SQLException e) {
            if (!shouldRecoverFromInvalidCursor(e, hasPriorOffset)) {
                throw hasPriorOffset && cursor != null ? withPrivilegeHint(withSnapshotModeHint(e)) : e;
            }
            logInvalidCursorRecovery(e);
            final String recoveryCursor = needsScanCursor(null, false) ? CockroachDBConnection.clusterTimestamp(stmt.getConnection()) : null;
            String recoveryQuery = buildSinkChangefeedQuery(tables, recoveryCursor, false);
            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Invalid-cursor recovery changefeed query: {}", withoutSinkUri(recoveryQuery));
            }
            executeSinkStatement(stmt, recoveryQuery);
            changefeedStartedWithoutCursor();
            recordCreatedJobId(stmt, tables);
            recordScanTimestamp(tables, recoveryCursor);
            recordScanAtStart(tables, isInitialScan(config.getInitialScanForSnapshotMode(false)));
            return true;
        }
    }

    /**
     * Returns {@code true} if a changefeed that is about to be created starts with an initial scan and has
     * no cursor yet. Such a changefeed gets the current cluster timestamp as its cursor, so that the
     * connector knows the timestamp of the scan (see {@link #isScanRow}).
     */
    private boolean needsScanCursor(String cursor, boolean hasPriorOffset) {
        return "yes".equals(config.getInitialScanForSnapshotMode(hasPriorOffset)) && !isTimestampCursor(cursor);
    }

    /** Remembers the cursor that the changefeed for the given tables was created with. */
    private void recordScanTimestamp(List<TableId> tables, String cursor) {
        final BigDecimal timestamp = isTimestampCursor(cursor) ? parseDecimalTimestamp(cursor) : null;
        if (timestamp != null) {
            tables.forEach(table -> scanTimestamps.put(table, timestamp));
        }
    }

    /** Returns {@code true} if both cursors are decimal timestamps and the first one is the earlier one. */
    private static boolean isEarlierThan(String cursor, String other) {
        final BigDecimal first = parseDecimalTimestamp(cursor);
        final BigDecimal second = parseDecimalTimestamp(other);
        return first != null && second != null && first.compareTo(second) < 0;
    }

    private static boolean isTimestampCursor(String cursor) {
        return cursor != null && !cursor.trim().isEmpty()
                && !CockroachDBOffsetContext.CURSOR_INITIAL.equals(cursor)
                && !CockroachDBOffsetContext.CURSOR_NOW.equals(cursor);
    }

    /**
     * Parses a CockroachDB decimal timestamp such as {@code 1795243641446371339.0000000000}. Returns
     * {@code null} for anything else, for example a cursor given as a date and time.
     */
    private static BigDecimal parseDecimalTimestamp(String timestamp) {
        if (timestamp == null) {
            return null;
        }
        try {
            return new BigDecimal(timestamp.trim());
        }
        catch (NumberFormatException e) {
            return null;
        }
    }

    private void initializeSnapshotLifecycle(List<TableId> tables, CockroachDBOffsetContext offsetContext) {
        // Drive the snapshot lifecycle for the changefeed initial scan so snapshot_completed,
        // source.snapshot, and the JMX snapshot metrics reflect reality. Completion is signalled on
        // the first resolved timestamp (see processChangefeedEvent), or for initial_only when the
        // scan ends (see completeInitialOnlySnapshot).
        if (initialScanInProgress) {
            offsetContext.markSnapshotRecord(SnapshotRecord.TRUE);
            if (snapshotProgressListener != null) {
                snapshotProgressListener.snapshotStarted(currentPartition);
            }
            LOGGER.info("Initial scan started for {} table(s)", tables.size());
        }
        else {
            // No initial scan (snapshot.mode no_data/never, or a valid prior cursor): there is
            // nothing to backfill, so mark the snapshot already completed.
            offsetContext.markSnapshotRecord(SnapshotRecord.FALSE);
            offsetContext.preSnapshotCompletion();
        }
    }

    /**
     * Partitions the tables into changefeed groups. A {@code maxPerGroup} of 0 or less (the default)
     * keeps every table in a single group, preserving the single-changefeed behavior. Otherwise the
     * tables are split into consecutive chunks of at most {@code maxPerGroup}.
     */
    static List<List<TableId>> partitionTables(List<TableId> tables, int maxPerGroup) {
        if (maxPerGroup <= 0 || tables.size() <= maxPerGroup) {
            return List.of(new ArrayList<>(tables));
        }
        List<List<TableId>> groups = new ArrayList<>();
        for (int i = 0; i < tables.size(); i += maxPerGroup) {
            groups.add(new ArrayList<>(tables.subList(i, Math.min(i + maxPerGroup, tables.size()))));
        }
        return groups;
    }

    /**
     * Routes event consumption to the appropriate sink-specific implementation.
     * Subscribes to all per-table topics in a single consumer for concurrent processing.
     */
    private void consumeChangefeedEvents(List<TableId> tables, CockroachDBOffsetContext offsetContext,
                                         ChangeEventSourceContext context, boolean hasPriorOffset)
            throws InterruptedException {
        String sinkType = config.getChangefeedSinkType();
        LOGGER.debug("Routing to sink consumer type='{}' for {} table(s)", sinkType, tables.size());
        switch (sinkType) {
            case "kafka":
                consumeFromKafkaTopics(tables, offsetContext, context);
                break;
            case "sinkless":
                consumeSinkless(tables, offsetContext, context, hasPriorOffset);
                break;
            default:
                throw new IllegalArgumentException(
                        "Unsupported changefeed sink type: '" + sinkType
                                + "'. Supported: kafka, sinkless. Planned: webhook, pubsub, cloudstorage.");
        }
    }

    /**
     * A changefeed job as listed by {@code SHOW CHANGEFEED JOBS}.
     */
    private record Job(String jobId, String status, String description) {
    }

    /**
     * Checks whether a running changefeed job already exists for the given table
     * using the same topic prefix as this connector instance.
     * Matches the fully-qualified table name and the topic prefix of the sink URI in the
     * changefeed job description to avoid false positives from changefeeds created by
     * other connector instances targeting the same tables with different topic prefixes.
     */
    boolean changefeedExists(CockroachDBConnection connection, TableId table, List<TableId> allIncludedTables) {
        // Read every job first, so a missing-option error can name all of this connector's jobs that
        // lack the option, not just the one that covers this table.
        return hasReusableChangefeed(listChangefeedJobs(connection), table, allIncludedTables, new HashSet<>());
    }

    /**
     * Looks in the listed jobs for a changefeed of this connector that covers the table, and checks
     * that the connector can use it.
     *
     * @param checkedJobs the ids of the jobs that were checked before; a job is checked, and reported
     *            in the log, once
     */
    private boolean hasReusableChangefeed(List<Job> jobs, TableId table, List<TableId> allIncludedTables, Set<String> checkedJobs) {
        String topicPrefix = resolveTopicPrefix();
        for (Job job : jobs) {
            String jobId = job.jobId();
            String status = job.status();
            String description = job.description();
            if (description != null && descriptionCapturesTable(description, table) && descriptionHasTopicPrefix(description, topicPrefix)) {
                if (!checkedJobs.add(jobId)) {
                    rememberTableOfJob(jobId, table);
                    return true;
                }
                if (!"running".equals(status)) {
                    throw new IllegalStateException("Found changefeed job " + jobId + " covering table " + table
                            + " with topic prefix '" + topicPrefix + "' in status '" + status + "'. Starting anyway would "
                            + "create a duplicate changefeed that double-produces into the same intermediate topics once "
                            + "the paused job resumes. Resume it (RESUME JOB " + jobId + ") or cancel it (CANCEL JOB "
                            + jobId + ") before starting the connector.");
                }
                // A changefeed with our topic prefix already covers this table. The connector
                // can only consume the enriched envelope, so refuse to reuse one created with a
                // different envelope rather than consuming it and failing to parse events. We
                // cannot fall back to creating our own here either: it would target the same
                // topics as the existing feed.
                if (!changefeedUsesEnrichedEnvelope(description)) {
                    throw new IllegalStateException("Found an existing running changefeed for table " + table
                            + " using topic prefix '" + topicPrefix + "' that was not created with envelope='enriched'. "
                            + "The CockroachDB connector can only consume the enriched envelope. Drop or recreate that "
                            + "changefeed with envelope='enriched' (and full_table_name), or use a different topic prefix.");
                }
                // With virtual_columns = 'null' an event has no value for a virtual column of the primary key.
                final List<String> virtualKeyColumns = changefeedSetsVirtualColumnsToNull(description) ? virtualKeyColumnsOf(table) : List.of();
                if (!virtualKeyColumns.isEmpty()) {
                    throw new IllegalStateException("Found running changefeed job " + jobId + " covering table " + table
                            + " with topic prefix '" + topicPrefix + "' that was created with virtual_columns = 'null'. The primary "
                            + "key of the table has the virtual computed column(s) " + virtualKeyColumns + ". "
                            + NO_VALUE_FOR_VIRTUAL_KEY_COLUMN + " To take the option away, run PAUSE JOB " + jobId
                            + ", wait until SHOW CHANGEFEED JOB " + jobId + " reports the status 'paused', and run ALTER CHANGEFEED "
                            + jobId + " UNSET virtual_columns and RESUME JOB " + jobId + ".");
                }
                // A streaming changefeed never finishes, so an initial_only run attached to it
                // would never complete its snapshot.
                if (isInitialOnly() && !changefeedScansOnly(description)) {
                    throw new IllegalStateException("Found running changefeed job " + jobId + " covering table " + table
                            + " with topic prefix '" + topicPrefix + "' that keeps streaming after its initial scan. "
                            + "snapshot.mode=initial_only needs a changefeed created with initial_scan='only', which ends "
                            + "once the scan completes. Cancel that job (CANCEL JOB " + jobId + ") or use a different "
                            + "topic prefix.");
                }
                // A reused changefeed has the options it was created with, plus any added later
                // with ALTER CHANGEFEED. One without diff cannot deliver the before images the
                // configuration promises, so fail fast instead of silently emitting updates
                // without them.
                if (isDiffRequested() && !changefeedHasDiffOption(description)) {
                    throw new IllegalStateException(missingOptionError(runningJobsWithout(jobs, topicPrefix, "diff"), jobId, table,
                            topicPrefix, "diff", "cockroachdb.changefeed.include.diff",
                            "Update events from such a changefeed cannot carry a before image."));
                }
                // Likewise, a reused changefeed without mvcc_timestamp cannot deliver the
                // per-row commit timestamp emitted as source.ts_hlc.
                if (isMvccTimestampRequested() && !changefeedHasOption(description, "mvcc_timestamp")) {
                    throw new IllegalStateException(missingOptionError(runningJobsWithout(jobs, topicPrefix, "mvcc_timestamp"), jobId,
                            table, topicPrefix, "mvcc_timestamp", "cockroachdb.changefeed.include.mvcc.timestamp",
                            "Events from such a changefeed cannot carry the row's MVCC timestamp."));
                }
                // And one without updated cannot deliver the timestamp that
                // cockroachdb.changefeed.include.updated promises as source.ts_hlc, unless the MVCC
                // timestamp is emitted there instead.
                if (config.isChangefeedIncludeUpdated() && !isInitialOnly() && !isMvccTimestampRequested()
                        && !changefeedHasOption(description, "updated")) {
                    throw new IllegalStateException(missingOptionError(runningJobsWithout(jobs, topicPrefix, "updated"), jobId, table,
                            topicPrefix, "updated", "cockroachdb.changefeed.include.updated",
                            "Events from such a changefeed cannot carry the timestamp of the updated option."));
                }
                // The timestamp of either option is in the source block of the events, which a changefeed
                // sends only when its enriched_properties option includes source. The option of the
                // changefeed counts here, not cockroachdb.changefeed.enriched.properties, which the
                // connector uses only for the changefeeds that it creates.
                if (isRowTimestampRequested() && !isInitialOnly() && !changefeedSendsSourceBlock(description)) {
                    throw new IllegalStateException(missingOptionError(runningJobsWithoutSourceBlock(jobs, topicPrefix), jobId, table,
                            topicPrefix, "enriched_properties = 'source'",
                            "enriched_properties = '" + enrichedPropertiesWithSource(description) + "'",
                            config.isChangefeedIncludeUpdated() ? "cockroachdb.changefeed.include.updated"
                                    : "cockroachdb.changefeed.include.mvcc.timestamp",
                            "Events from such a changefeed have no source block, which carries the timestamp.")
                            + " " + KEEP_ENRICHED_PROPERTIES);
                }
                if (!config.isChangefeedIncludeDiff() && changefeedHasDiffOption(description)) {
                    LOGGER.warn("Reusing changefeed for table {} that was created with the diff option while "
                            + "cockroachdb.changefeed.include.diff is disabled; update events will carry before images.",
                            table);
                }
                // The option splits a table that has more than one column family. A table with one column
                // family is not split, so the changefeed can be one that works.
                if (changefeedHasOption(description, SPLIT_COLUMN_FAMILIES)) {
                    LOGGER.warn("Reusing changefeed job {}, which was created with {}. If one of its tables has more than one "
                            + "column family, CockroachDB writes the changes of that table to one topic per column family, "
                            + "and the connector receives none of them. {}", jobId, SPLIT_COLUMN_FAMILIES, NO_CHANGEFEED_PER_COLUMN_FAMILY);
                }
                // The captured table set is frozen at job creation. If tables were removed
                // from table.include.list since, the reused job keeps streaming them at full
                // volume into intermediate topics that nothing consumes.
                List<String> extraTables = findExtraCapturedTables(description, allIncludedTables);
                if (!extraTables.isEmpty()) {
                    LOGGER.warn("Reused changefeed job {} also captures table(s) {} that are not in "
                            + "table.include.list. The job keeps streaming them into intermediate topics that "
                            + "this connector does not consume, wasting changefeed work, network, and broker "
                            + "storage. To capture only the configured tables, stop the connector, run "
                            + "CANCEL JOB {}, and restart the connector so it recreates the changefeed.",
                            jobId, extraTables, jobId);
                }
                if (!reusedCursorsRecorded) {
                    recordCursorsOfRunningJobs(jobs, topicPrefix, allIncludedTables);
                    reusedCursorsRecorded = true;
                    reportJobsWithoutUpdated(runningJobsWithout(jobs, topicPrefix, "updated"));
                    reportJobsWithoutSourceBlock(runningJobsWithoutSourceBlock(jobs, topicPrefix));
                    reportJobsWithoutResolved(runningJobsWithout(jobs, topicPrefix, "resolved"));
                }
                rememberTableOfJob(jobId, table);
                return true;
            }
        }
        return false;
    }

    /** Remembers that the reused changefeed job covers the table. */
    private void rememberTableOfJob(String jobId, TableId table) {
        final List<TableId> tables = changefeedJobs.computeIfAbsent(Long.parseLong(jobId), id -> new ArrayList<>());
        if (!tables.contains(table)) {
            tables.add(table);
        }
    }

    /**
     * Names the reused changefeeds that were created without the {@code updated} option, for example by
     * an earlier version of the connector, and says how to add it. The connector works without it, but
     * then it has no timestamp to tell scan rows from inserted rows, or copies of an event from new
     * events (see {@link #isScanRow} and {@link #createEventId}).
     */
    private void reportJobsWithoutUpdated(List<String> jobIds) {
        if (jobIds.isEmpty() || isInitialOnly()) {
            return;
        }
        LOGGER.info("Reusing changefeed job(s) {}, created without the updated option. For their events the connector cannot "
                + "recognize the rows of an initial scan by their timestamp, and it cannot recognize an event that CockroachDB "
                + "delivers more than once. A changefeed that the connector creates has the option. To add it to an existing "
                + "changefeed, run PAUSE JOB <job_id>, wait until SHOW CHANGEFEED JOB <job_id> reports the status 'paused', and "
                + "run ALTER CHANGEFEED <job_id> SET updated and RESUME JOB <job_id>.", String.join(", ", jobIds));
    }

    /**
     * Names the reused changefeeds whose events have no source block, and says how to add it. The
     * timestamp that the {@code updated} option adds to an event is in that block, so without it the
     * connector is as limited as without the option (see {@link #reportJobsWithoutUpdated}).
     */
    private void reportJobsWithoutSourceBlock(List<String> jobIds) {
        if (jobIds.isEmpty() || isInitialOnly()) {
            return;
        }
        LOGGER.info("Reusing changefeed job(s) {}, whose enriched_properties option does not include source. Their events "
                + "have no source block, which carries the timestamp of an event, so the connector cannot recognize the rows "
                + "of an initial scan by their timestamp, and it cannot recognize an event that CockroachDB delivers more than "
                + "once. A changefeed that the connector creates sends the block unless "
                + "cockroachdb.changefeed.enriched.properties leaves it out. To add it to an existing changefeed, run "
                + "PAUSE JOB <job_id>, wait until SHOW CHANGEFEED JOB <job_id> reports the status 'paused', and run "
                + "ALTER CHANGEFEED <job_id> SET enriched_properties = 'source' and RESUME JOB <job_id>. " + KEEP_ENRICHED_PROPERTIES,
                String.join(", ", jobIds));
    }

    /**
     * Names the reused changefeeds that were created without the {@code resolved} option. The stored
     * cursor is the resolved timestamp that all changefeeds have reached (see
     * {@link ResolvedTimestamps}), so it stays where it is for as long as one of them reports none.
     */
    private void reportJobsWithoutResolved(List<String> jobIds) {
        if (jobIds.isEmpty() || isInitialOnly()) {
            return;
        }
        LOGGER.warn("Reusing changefeed job(s) {}, created without the resolved option. Such a changefeed reports no resolved "
                + "timestamps, so the connector does not know how far it has come, and the cursor in the connector's offsets "
                + "does not advance. A changefeed that the connector creates has the option. To add it to an existing "
                + "changefeed, run PAUSE JOB <job_id>, wait until SHOW CHANGEFEED JOB <job_id> reports the status 'paused', and "
                + "run ALTER CHANGEFEED <job_id> SET resolved = '{}' and RESUME JOB <job_id>.",
                String.join(", ", jobIds), config.getChangefeedResolvedInterval());
    }

    /**
     * Remembers the cursor of every running changefeed that has this connector's topic prefix, for the
     * tables that it covers. The jobs do not have to line up with the connector's own groups of tables,
     * for example after {@code cockroachdb.changefeed.max.tables.per.changefeed} was changed.
     */
    private void recordCursorsOfRunningJobs(List<Job> jobs, String topicPrefix, List<TableId> includedTables) {
        for (Job job : jobs) {
            final String description = job.description();
            if (!"running".equals(job.status()) || !descriptionHasTopicPrefix(description, topicPrefix)) {
                continue;
            }
            final BigDecimal cursor = changefeedCursor(description);
            if (cursor != null) {
                // The table list of the job is parsed once, not once for every included table.
                final List<List<String>> captured = parseChangefeedTableComponents(description);
                for (TableId included : includedTables) {
                    final List<String> expected = tableIdComponents(included);
                    if (captured.stream().anyMatch(candidate -> qualifiedSuffixMatches(candidate, expected))) {
                        scanTimestamps.put(included, cursor);
                        scansAtStart.put(included, scanAtStartOf(description));
                    }
                }
            }
        }
    }

    /**
     * Returns {@code true} if the sink URI in a {@code SHOW CHANGEFEED JOBS} description has exactly the
     * given topic prefix. The prefix is the value of the {@code topic_prefix} parameter, which ends at the
     * next parameter or at the end of the URI. Looking for the text {@code topic_prefix=<prefix>} alone
     * would also accept a longer prefix that starts with it, for example {@code crdb.v2.} for
     * {@code crdb.}, which is the changefeed of another connector.
     */
    static boolean descriptionHasTopicPrefix(String description, String topicPrefix) {
        if (description == null) {
            return false;
        }
        // In the form in which the connector writes it into the URI (see sinkUriParameter).
        final String parameter = "topic_prefix=" + sinkUriParameter(topicPrefix);
        for (int start = description.indexOf(parameter); start >= 0; start = description.indexOf(parameter, start + 1)) {
            final int end = start + parameter.length();
            final boolean startsParameter = start > 0 && (description.charAt(start - 1) == '?' || description.charAt(start - 1) == '&');
            final boolean endsValue = end == description.length() || description.charAt(end) == '&' || description.charAt(end) == '\'';
            if (startsParameter && endsValue) {
                return true;
            }
        }
        return false;
    }

    /**
     * Lists the changefeed jobs, and waits for the jobs of this connector whose cancellation was
     * requested. Such a job keeps writing to the intermediate topics until CockroachDB carries the
     * cancellation out. A changefeed that the connector created in the meantime for the same tables
     * would write the same events next to it.
     */
    private List<Job> jobsWithoutPendingCancellation(CockroachDBConnection connection) throws InterruptedException {
        final String topicPrefix = resolveTopicPrefix();
        List<String> canceling = List.of();
        for (int attempt = 0; attempt <= CANCELLATION_WAIT_ATTEMPTS; attempt++) {
            final List<Job> jobs = listChangefeedJobs(connection);
            canceling = jobs.stream()
                    .filter(job -> "cancel-requested".equals(job.status()) && descriptionHasTopicPrefix(job.description(), topicPrefix))
                    .map(Job::jobId)
                    .collect(Collectors.toList());
            if (canceling.isEmpty()) {
                return jobs;
            }
            if (attempt == 0) {
                LOGGER.info("Waiting until CockroachDB has canceled changefeed job(s) {}, which can still write to the "
                        + "intermediate topics", canceling);
            }
            Thread.sleep(cancellationWaitIntervalMs);
        }
        throw new IllegalStateException("Changefeed job(s) " + canceling + " with topic prefix '" + topicPrefix + "' are still being "
                + "canceled. Start the connector when SHOW CHANGEFEED JOBS reports them as canceled.");
    }

    /**
     * Lists the changefeed jobs that could belong to this connector. A failed query reconnects and is
     * retried once. If that fails too, the task fails: creating a changefeed without knowing whether one
     * already runs could start a second one that double-produces into the same topics
     * (debezium/dbz#3037).
     */
    private static List<Job> listChangefeedJobs(CockroachDBConnection connection) {
        try {
            return queryChangefeedJobs(connection);
        }
        catch (SQLException first) {
            LOGGER.warn("Checking existing changefeed jobs failed ({}); reconnecting and retrying", first.getMessage());
            try {
                connection.close();
            }
            catch (SQLException closeFailure) {
                LOGGER.debug("Closing the connection after the failed check failed: {}", closeFailure.getMessage());
            }
            try {
                return queryChangefeedJobs(connection);
            }
            catch (SQLException second) {
                // The SQLException in the cause chain makes the error handler treat the failure as retriable
                throw new DebeziumException("Checking existing changefeed jobs failed after reconnecting", second);
            }
        }
    }

    private static List<Job> queryChangefeedJobs(CockroachDBConnection connection) throws SQLException {
        // Paused jobs are matched too: a paused job is invisible to a running-only check,
        // so a restart would create an identical twin that double-produces once the paused
        // job resumes (debezium/dbz#2462). Canceled and failed jobs are correctly ignored.
        String query = "SELECT job_id, status, description FROM [SHOW CHANGEFEED JOBS] "
                + "WHERE status IN ('running', 'paused', 'pause-requested', 'cancel-requested')";
        List<Job> jobs = new ArrayList<>();
        try (Statement stmt = connection.connection().createStatement();
                ResultSet rs = stmt.executeQuery(query)) {
            while (rs.next()) {
                jobs.add(new Job(rs.getString(1), rs.getString(2), rs.getString(3)));
            }
        }
        return jobs;
    }

    /**
     * Returns the ids of the running changefeed jobs with this connector's topic prefix and the
     * enriched envelope that do not use the given option.
     */
    private static List<String> runningJobsWithout(List<Job> jobs, String topicPrefix, String option) {
        return jobs.stream()
                .filter(job -> "running".equals(job.status()) && descriptionHasTopicPrefix(job.description(), topicPrefix)
                        && changefeedUsesEnrichedEnvelope(job.description()) && !changefeedHasOption(job.description(), option))
                .map(Job::jobId)
                .distinct()
                .collect(Collectors.toList());
    }

    /**
     * Returns the ids of the running changefeed jobs with this connector's topic prefix and the
     * enriched envelope whose events have no source block.
     */
    private static List<String> runningJobsWithoutSourceBlock(List<Job> jobs, String topicPrefix) {
        return jobs.stream()
                .filter(job -> "running".equals(job.status()) && descriptionHasTopicPrefix(job.description(), topicPrefix)
                        && changefeedUsesEnrichedEnvelope(job.description()) && !changefeedSendsSourceBlock(job.description()))
                .map(Job::jobId)
                .distinct()
                .collect(Collectors.toList());
    }

    /**
     * Builds the error for reused changefeeds that lack an option the configuration needs, naming every
     * affected job. CockroachDB can add the option with ALTER CHANGEFEED once the job is paused; PAUSE
     * JOB only requests the pause, so the operator has to wait for the paused status first
     * (debezium/dbz#2967). Alternatively, the jobs can be canceled so the connector creates new ones.
     */
    static String missingOptionError(List<String> jobIds, String matchedJobId, TableId table, String topicPrefix, String option,
                                     String property, String consequence) {
        return missingOptionError(jobIds, matchedJobId, table, topicPrefix, option, option, property, consequence);
    }

    /**
     * Like {@link #missingOptionError(List, String, TableId, String, String, String, String)}, for an
     * option whose value depends on the changefeed: {@code optionOfTheJob} is what {@code ALTER
     * CHANGEFEED} has to set for the matched job. It is named when that job is the only one.
     */
    static String missingOptionError(List<String> jobIds, String matchedJobId, TableId table, String topicPrefix, String option,
                                     String optionOfTheJob, String property, String consequence) {
        String waitForPause = "reports the status 'paused' (ALTER CHANGEFEED rejects a job that is not paused yet), run ";
        if (jobIds.size() <= 1) {
            String id = matchedJobId;
            return "Found existing running changefeed job " + id + " for table " + table + " using topic prefix '" + topicPrefix
                    + "' that does not use the " + option + " option, but " + property + " is enabled. " + consequence
                    + " To add the option to the existing changefeed, run PAUSE JOB " + id + ", wait until SHOW CHANGEFEED JOB " + id + " "
                    + waitForPause + "ALTER CHANGEFEED " + id + " SET " + optionOfTheJob + " and RESUME JOB " + id + ", and then restart the "
                    + "connector. Alternatively, cancel the job (CANCEL JOB " + id + ") and restart the connector so that it creates a "
                    + "changefeed with " + option + ", or disable " + property + ".";
        }
        return "Found existing running changefeed jobs " + String.join(", ", jobIds) + " using topic prefix '" + topicPrefix
                + "' that do not use the " + option + " option, including job " + matchedJobId + " for table " + table + ", but "
                + property + " is enabled. " + consequence + " To add the option to each existing changefeed, run PAUSE JOB <job_id>, "
                + "wait until SHOW CHANGEFEED JOB <job_id> " + waitForPause + "ALTER CHANGEFEED <job_id> SET " + option
                + " and RESUME JOB <job_id>, and then restart the connector. Alternatively, cancel the jobs (CANCEL JOB <job_id>) and "
                + "restart the connector so that it creates changefeeds with " + option + ", or disable " + property + ".";
    }

    /**
     * Returns {@code true} if a {@code SHOW CHANGEFEED JOBS} description indicates the changefeed
     * was created with the enriched envelope. The connector can only consume the enriched envelope,
     * so this guards reuse of a pre-existing changefeed. Whitespace is normalized because the
     * description may render the option as {@code envelope = 'enriched'} or {@code envelope='enriched'}.
     */
    /**
     * Returns {@code true} if a {@code SHOW CHANGEFEED JOBS} description lists the {@code diff}
     * option. Only the option list inside {@code WITH OPTIONS (...)} is inspected, so table names
     * that contain the word diff do not match.
     */
    static boolean changefeedHasDiffOption(String description) {
        return changefeedHasOption(description, "diff");
    }

    /**
     * Returns {@code true} if the changefeed should be created with {@code mvcc_timestamp}. CockroachDB
     * rejects {@code mvcc_timestamp} together with {@code initial_scan='only'}, which is what
     * {@code snapshot.mode=initial_only} maps to, so the option is skipped in that mode.
     */
    boolean isMvccTimestampRequested() {
        return config.isChangefeedIncludeMvccTimestamp()
                && config.getSnapshotMode() != CockroachDBConnectorConfig.SnapshotMode.INITIAL_ONLY;
    }

    private boolean isInitialOnly() {
        return config.getSnapshotMode() == CockroachDBConnectorConfig.SnapshotMode.INITIAL_ONLY;
    }

    /**
     * Returns {@code true} if the changefeed should be created with {@code diff}. Like
     * {@code mvcc_timestamp}, CockroachDB rejects it together with {@code initial_scan='only'}.
     */
    boolean isDiffRequested() {
        return config.isChangefeedIncludeDiff() && !isInitialOnly();
    }

    /** Returns {@code true} if the configuration asks for the commit timestamp of each row in {@code source.ts_hlc}. */
    private boolean isRowTimestampRequested() {
        return config.isChangefeedIncludeUpdated() || config.isChangefeedIncludeMvccTimestamp();
    }

    /** Both {@code initial_scan='yes'} and {@code initial_scan='only'} emit the existing rows first. */
    private static boolean isInitialScan(String initialScan) {
        return "yes".equals(initialScan) || "only".equals(initialScan);
    }

    /**
     * Returns {@code true} if a {@code SHOW CHANGEFEED JOBS} description shows a changefeed created with
     * {@code initial_scan='only'}, which ends once its scan completes.
     */
    static boolean changefeedScansOnly(String description) {
        return description != null && description.replaceAll("\\s+", "").contains("initial_scan='only'");
    }

    /** Records the job id that {@code CREATE CHANGEFEED ... INTO} returns. */
    private void recordCreatedJobId(Statement stmt, List<TableId> tables) throws SQLException {
        try (ResultSet rs = stmt.getResultSet()) {
            if (rs != null && rs.next()) {
                changefeedJobs.put(rs.getLong(1), new ArrayList<>(tables));
            }
        }
    }

    /**
     * Returns {@code true} once an initial_only changefeed has written its whole scan to the
     * intermediate topics and the consumer has read all of it. CockroachDB cannot emit resolved
     * timestamps with {@code initial_scan='only'}. Instead it marks the changefeed job succeeded after
     * every row has been written to the sink, so the scan has been delivered when all jobs of this run
     * have succeeded and the consumer has reached the end offsets taken after that.
     */
    private boolean initialOnlyScanDelivered(KafkaConsumer<String, String> consumer, List<String> topicNames) throws SQLException {
        if (initialOnlyEndOffsets == null) {
            long now = clock.currentTimeInMillis();
            if (now < nextInitialOnlyJobCheck) {
                return false;
            }
            nextInitialOnlyJobCheck = now + INITIAL_ONLY_JOB_CHECK_INTERVAL_MS;
            if (!changefeedJobsSucceeded(new ArrayList<>(changefeedJobs.keySet()))) {
                return false;
            }
            List<TopicPartition> partitions = new ArrayList<>();
            for (String topic : topicNames) {
                List<PartitionInfo> infos = consumer.partitionsFor(topic);
                if (infos != null) {
                    for (PartitionInfo info : infos) {
                        partitions.add(new TopicPartition(topic, info.partition()));
                    }
                }
            }
            Map<TopicPartition, Long> beginning = consumer.beginningOffsets(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            Map<TopicPartition, Long> toRead = new HashMap<>();
            for (TopicPartition partition : partitions) {
                long endOffset = end.getOrDefault(partition, 0L);
                if (endOffset > beginning.getOrDefault(partition, 0L)) {
                    toRead.put(partition, endOffset);
                }
            }
            initialOnlyEndOffsets = toRead;
            LOGGER.info("Changefeed job(s) {} finished the initial scan, reading the intermediate topics up to {}", changefeedJobs.keySet(), toRead);
        }
        Set<TopicPartition> assigned = consumer.assignment();
        for (Map.Entry<TopicPartition, Long> entry : initialOnlyEndOffsets.entrySet()) {
            if (!assigned.contains(entry.getKey()) || consumer.position(entry.getKey()) < entry.getValue()) {
                return false;
            }
        }
        return true;
    }

    /**
     * The status of a changefeed job and its error, as listed by {@code SHOW CHANGEFEED JOBS}.
     */
    record JobStatus(String status, String error) {
    }

    /**
     * Returns {@code true} once every given changefeed job has succeeded, and fails the run when a job
     * ends with a failure status. While it waits, it periodically logs the job statuses, and warns when
     * a job is paused, because the scan does not continue until the job is resumed. A failed status
     * query reconnects and is retried once. If that fails too, the task fails, so that the runtime
     * restarts it with its usual backoff and {@code errors.max.retries} limit instead of this check
     * retrying every second. The restarted task reuses the job and keeps waiting for it.
     */
    boolean changefeedJobsSucceeded(List<Long> jobIds) {
        if (jobIds.isEmpty()) {
            throw new IllegalStateException("snapshot.mode=initial_only found no changefeed job to wait for");
        }
        Map<Long, JobStatus> statuses = changefeedJobStatuses(jobIds);
        Map<Long, String> waiting = new LinkedHashMap<>();
        for (Long jobId : jobIds) {
            JobStatus jobStatus = statuses.get(jobId);
            String status = jobStatus == null ? "unknown" : jobStatus.status();
            if (FAILED_CHANGEFEED_JOB_STATUSES.contains(status)) {
                throw new IllegalStateException("Changefeed job " + jobId + " that performs the snapshot.mode=initial_only "
                        + "scan ended with status '" + status + "': " + jobStatus.error());
            }
            if (!"succeeded".equals(status)) {
                waiting.put(jobId, status);
            }
        }
        if (waiting.isEmpty()) {
            return true;
        }
        logInitialOnlyWait(waiting);
        return false;
    }

    private void logInitialOnlyWait(Map<Long, String> waiting) {
        long now = clock.currentTimeInMillis();
        if (now < nextInitialOnlyWaitLog) {
            return;
        }
        nextInitialOnlyWaitLog = now + INITIAL_ONLY_WAIT_LOG_INTERVAL_MS;
        String resume = waiting.entrySet().stream()
                .filter(entry -> entry.getValue().startsWith("pause"))
                .map(entry -> "RESUME JOB " + entry.getKey())
                .collect(Collectors.joining("; "));
        if (resume.isEmpty()) {
            LOGGER.info("snapshot.mode=initial_only is waiting for changefeed job(s) {} to finish the initial scan", waiting);
        }
        else {
            LOGGER.warn("snapshot.mode=initial_only is waiting for changefeed job(s) {}. A paused job does not continue the scan "
                    + "until it is resumed: {}", waiting, resume);
        }
    }

    /**
     * Returns the status and error of each given changefeed job, keyed by job id.
     */
    /**
     * Reads the status of the given changefeed jobs. A failed query reconnects and is retried once.
     */
    private Map<Long, JobStatus> changefeedJobStatuses(List<Long> jobIds) {
        try {
            return queryChangefeedJobStatuses(jobIds);
        }
        catch (SQLException first) {
            LOGGER.warn("Checking changefeed job(s) {} failed ({}); reconnecting and retrying", jobIds, first.getMessage());
            try {
                reconnectSchemaRefreshConnection();
                return queryChangefeedJobStatuses(jobIds);
            }
            catch (SQLException second) {
                // The SQLException in the cause chain makes the error handler treat the failure as retriable
                throw new DebeziumException("Checking changefeed job(s) " + jobIds + " failed after reconnecting", second);
            }
        }
    }

    /**
     * Asks CockroachDB from time to time whether the changefeed jobs that fill the intermediate topics
     * still run. CockroachDB reports the end of a changefeed job nowhere else: its topics just stay
     * silent, and the connector would wait for events that never come.
     * <p>A job that has ended, because it failed or because it was canceled, stops the task. The next
     * start creates a changefeed for its tables at the stored cursor, or at the point that the offsets
     * hold for a table (see {@link #rememberStartsLaterThan}). Neither is ahead of what the topics of
     * the tables hold (see {@link ResolvedTimestamps}). A paused job is reported once, since it delivers
     * again when it is resumed.
     * <p>CockroachDB accepts a changefeed into a sink at a cursor that is older than the garbage
     * collection threshold and fails its job afterwards, unlike a sinkless changefeed, whose statement it
     * rejects. With {@code snapshot.mode=when_needed} the connector then creates a new changefeed with an
     * initial scan for the tables of that job. With the other modes the task stops.
     */
    void checkChangefeedJobs(CockroachDBOffsetContext offsetContext) throws SQLException {
        if (changefeedJobs.isEmpty()) {
            return;
        }
        final long now = clock.currentTimeInMillis();
        if (nextChangefeedJobCheck == 0) {
            nextChangefeedJobCheck = now + FIRST_CHANGEFEED_JOB_CHECK_DELAY_MS;
            return;
        }
        if (now < nextChangefeedJobCheck) {
            return;
        }
        nextChangefeedJobCheck = now + CHANGEFEED_JOB_CHECK_INTERVAL_MS;

        final List<Long> jobIds = new ArrayList<>(changefeedJobs.keySet());
        final Map<Long, JobStatus> statuses = changefeedJobStatuses(jobIds);
        final Set<Long> replacements = new HashSet<>();
        for (Long jobId : jobIds) {
            final JobStatus jobStatus = statuses.get(jobId);
            final String status = jobStatus == null ? "unknown" : jobStatus.status();
            final List<TableId> tables = changefeedJobs.get(jobId);
            if ("running".equals(status)) {
                if (pausedChangefeedJobs.remove(jobId)) {
                    LOGGER.info("Changefeed job {} runs again", jobId);
                }
                continue;
            }
            if ("paused".equals(status) || "pause-requested".equals(status)) {
                if (pausedChangefeedJobs.add(jobId)) {
                    LOGGER.warn("Changefeed job {} is paused. The connector receives no changes of the table(s) {} until the job "
                            + "runs again (RESUME JOB {}).", jobId, tables, jobId);
                }
                continue;
            }
            if ("cancel-requested".equals(status)) {
                // The job writes until CockroachDB carries the cancellation out, which takes seconds. The
                // task stops when the job has stopped, so that a restart does not find it still writing.
                nextChangefeedJobCheck = now + FIRST_CHANGEFEED_JOB_CHECK_DELAY_MS;
                continue;
            }
            final String error = jobStatus == null || jobStatus.error() == null ? "" : jobStatus.error();
            // A job that fails goes through the status reverting, with its error set already.
            if (("failed".equals(status) || "reverting".equals(status)) && isInvalidCursorMessage(error)) {
                if (replacementChangefeedJobs.contains(jobId)) {
                    throw new DebeziumException("Changefeed job " + jobId + " for the table(s) " + tables + ", which the connector "
                            + "created with a new initial scan in place of a job that had failed at its cursor, failed as well: "
                            + error + ". The connector does not start a further scan.");
                }
                if (config.getSnapshotMode() == CockroachDBConnectorConfig.SnapshotMode.WHEN_NEEDED) {
                    LOGGER.warn("Changefeed job {} failed because CockroachDB no longer has the changes since its cursor, and "
                            + "snapshot.mode=when_needed is configured. Creating a changefeed with an initial scan for the "
                            + "table(s) {}. Existing rows will be re-read and duplicate events can be emitted. Deletes that "
                            + "occurred since that cursor cannot be recovered by this snapshot and will be lost. "
                            + "CockroachDB error: {}", jobId, tables, error);
                    changefeedJobs.remove(jobId);
                    final Set<Long> jobsBefore = new HashSet<>(changefeedJobs.keySet());
                    createChangefeedWithInitialScan(tables, offsetContext);
                    changefeedJobs.keySet().stream().filter(id -> !jobsBefore.contains(id)).forEach(replacements::add);
                    replacementChangefeedJobs.addAll(replacements);
                    continue;
                }
                throw new DebeziumException("Changefeed job " + jobId + " for the table(s) " + tables + " failed because CockroachDB "
                        + "no longer has the changes since its cursor: " + error + ". Reconfigure the connector to use the snapshot "
                        + "mode when_needed, which starts again with an initial scan in this case.");
            }
            if (isColumnFamilyError(error)) {
                // A changefeed that the connector creates after a restart ends in the same way.
                throw new DebeziumException("Changefeed job " + jobId + " for the table(s) " + tables + " has ended with the status '"
                        + status + "': " + error + (error.endsWith(".") ? " " : ". ") + COLUMN_FAMILY_HINT);
            }
            throw new DebeziumException("Changefeed job " + jobId + " for the table(s) " + tables + " has ended with the status '"
                    + status + "'" + (error.isEmpty() ? "" : ": " + error) + ". The connector receives no more changes of these "
                    + "tables. Restart the connector to create a changefeed for them. It continues where the connector's offsets "
                    + "say, or starts like on a first start if they hold no cursor.");
        }
        final List<TableId> captured = changefeedJobs.values().stream().flatMap(List::stream).collect(Collectors.toList());
        if (!replacements.isEmpty() && tablesInScan.containsAll(captured)) {
            // With this replacement every captured table is being scanned, so this is a scan phase of the
            // connector, like the scan with which snapshot.mode=when_needed answers a cursor that CockroachDB
            // rejects at the start. With more than one changefeed, the jobs do not always fail before the same
            // look at them. While the changefeed of another table goes on, or the scan of its replacement is
            // through, the scan concerns its own tables only.
            initialScanInProgress = true;
            initializeSnapshotLifecycle(captured, offsetContext);
        }
    }

    /**
     * Creates a changefeed that starts with an initial scan, for tables whose changefeed failed because
     * CockroachDB no longer has the changes since its cursor.
     */
    void createChangefeedWithInitialScan(List<TableId> tables, CockroachDBOffsetContext offsetContext) throws SQLException {
        try (Statement stmt = jobConnection().createStatement()) {
            createScanningChangefeed(stmt, tables, CockroachDBConnection.clusterTimestamp(stmt.getConnection()));
            // The failed changefeed has delivered nothing since its cursor, and this scan starts at the current time.
            changefeedStartedWithoutCursor();
            LOGGER.info("Created changefeed for tables: {}", tables);
        }
        // Until the scan is through, the stored cursor stays behind it. The other tables can be ahead of the
        // cursor as well, and the cursor can be one that CockroachDB no longer covers.
        rememberStartsLaterThan(offsetContext.getCursor(), offsetContext);
    }

    /** The connection on which the connector reads the status of its changefeed jobs and replaces a failed one. */
    Connection jobConnection() throws SQLException {
        return schemaRefreshConnection.connection();
    }

    Map<Long, JobStatus> queryChangefeedJobStatuses(List<Long> jobIds) throws SQLException {
        final Connection connection = jobConnection();
        final String ids = jobIds.stream().map(String::valueOf).collect(Collectors.joining(", "));
        final Map<Long, JobStatus> statuses = new HashMap<>();
        final int networkTimeout = connection.getNetworkTimeout();
        connection.setNetworkTimeout(Runnable::run, CHANGEFEED_JOB_QUERY_TIMEOUT_MS);
        try (Statement stmt = connection.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT job_id, status, error FROM [SHOW CHANGEFEED JOBS] WHERE job_id IN (" + ids + ")")) {
            while (rs.next()) {
                statuses.put(rs.getLong(1), new JobStatus(rs.getString(2), rs.getString(3)));
            }
        }
        finally {
            try {
                connection.setNetworkTimeout(Runnable::run, networkTimeout);
            }
            catch (SQLException e) {
                // A connection that timed out is closed. The caller replaces it.
                LOGGER.debug("Could not restore the network timeout of the connection: {}", e.getMessage());
            }
        }
        return statuses;
    }

    /**
     * Returns the position to mirror to the consumer group for each given partition: one past the
     * position stored in the Debezium offset. In initial_only mode the record held back as the final
     * snapshot record is not stored until it is dispatched, so the group never gets ahead of the
     * Debezium offset.
     */
    static Map<TopicPartition, OffsetAndMetadata> dispatchedPositions(Collection<TopicPartition> partitions, CockroachDBOffsetContext offsetContext) {
        Map<TopicPartition, OffsetAndMetadata> positions = new HashMap<>();
        for (TopicPartition partition : partitions) {
            Long stored = offsetContext.getConsumerOffset(kafkaConsumerOffsetKey(partition.topic(), partition.partition()));
            if (stored != null) {
                positions.put(partition, new OffsetAndMetadata(stored + 1));
            }
        }
        return positions;
    }

    /**
     * Mirrors the positions after the final snapshot record of an initial_only run, which is dispatched
     * after the last regular mirror. The consumer closes right after this, so the commit is synchronous;
     * as with the regular mirror, a failure is not fatal.
     */
    private static void mirrorFinalPositionsToGroup(KafkaConsumer<String, String> consumer, Map<TopicPartition, OffsetAndMetadata> positions) {
        if (positions.isEmpty()) {
            return;
        }
        try {
            consumer.commitSync(positions, Duration.ofSeconds(10));
        }
        catch (Exception e) {
            LOGGER.debug("Failed to mirror the final consumer positions to the Kafka group: {}", e.getMessage());
        }
    }

    /**
     * Ends an initial_only snapshot. The held-back final event is dispatched as the last snapshot record
     * with {@code snapshot_completed=true} in its offset, so a restart does not scan again even when
     * heartbeats are disabled. Then the snapshot is reported complete.
     */
    private void completeInitialOnlySnapshot(CockroachDBOffsetContext offsetContext) throws InterruptedException {
        offsetContext.preSnapshotCompletion();
        if (pendingInitialOnlyEvent != null) {
            offsetContext.markSnapshotRecord(SnapshotRecord.LAST);
            dispatchPendingInitialOnlyEvent(offsetContext);
        }
        initialScanInProgress = false;
        offsetContext.markSnapshotRecord(SnapshotRecord.FALSE);
        if (snapshotProgressListener != null && currentPartition != null) {
            try {
                snapshotProgressListener.snapshotCompleted(currentPartition);
            }
            catch (Exception e) {
                LOGGER.warn("Snapshot metrics completion notification failed: {}", e.getMessage());
            }
        }
        // Like the relational snapshot sources, send a heartbeat once the snapshot is complete. When every
        // captured table is empty, no record carries snapshot_completed=true and this heartbeat stores
        // it. With heartbeat.interval.ms=0 heartbeats are disabled and this is a no-op.
        dispatcher.alwaysDispatchHeartbeatEvent(currentPartition, offsetContext);
    }

    private void dispatchPendingInitialOnlyEvent(CockroachDBOffsetContext offsetContext) throws InterruptedException {
        PendingChangefeedEvent pending = pendingInitialOnlyEvent;
        if (pending == null) {
            return;
        }
        pendingInitialOnlyEvent = null;
        if (pending.consumerOffsetKey() != null) {
            offsetContext.setConsumerOffset(pending.consumerOffsetKey(), pending.consumerOffset());
        }
        processChangefeedEvent(pending.keyJson(), pending.valueJson(), pending.table(), offsetContext);
    }

    /**
     * A changefeed event held back in initial_only mode, with its intermediate topic position when it
     * came from kafka (see {@link #completeInitialOnlySnapshot}).
     */
    private record PendingChangefeedEvent(String keyJson, String valueJson, TableId table, String consumerOffsetKey, long consumerOffset) {
    }

    /**
     * Returns {@code true} if a {@code SHOW CHANGEFEED JOBS} description lists the given option inside
     * {@code WITH OPTIONS (...)}, by its name alone (for example {@code diff} or {@code mvcc_timestamp})
     * or with a value (for example {@code resolved = '10s'}).
     */
    static boolean changefeedHasOption(String description, String optionName) {
        return changefeedOptions(description).stream().anyMatch(option -> optionName.equals(option.split("=", 2)[0].trim()));
    }

    /**
     * Returns {@code true} if the {@code enriched_properties} option in a {@code SHOW CHANGEFEED JOBS}
     * description includes {@code source}. Only then do the events of the changefeed carry the source
     * block.
     */
    static boolean changefeedSendsSourceBlock(String description) {
        for (String option : changefeedOptions(description)) {
            final String[] nameAndValue = option.split("=", 2);
            if (nameAndValue.length == 2 && "enriched_properties".equals(nameAndValue[0].trim())) {
                return Arrays.stream(nameAndValue[1].replace("'", "").split(",")).anyMatch(property -> "source".equals(property.trim()));
            }
        }
        return false;
    }

    /**
     * Returns the value of {@code enriched_properties} that adds {@code source} to the properties that a
     * changefeed has according to its {@code SHOW CHANGEFEED JOBS} description. {@code ALTER CHANGEFEED}
     * replaces the value of the option, so a statement that names {@code source} alone would take away a
     * block that the changefeed sends to other consumers.
     */
    static String enrichedPropertiesWithSource(String description) {
        final List<String> properties = new ArrayList<>();
        for (String option : changefeedOptions(description)) {
            final String[] nameAndValue = option.split("=", 2);
            if (nameAndValue.length == 2 && "enriched_properties".equals(nameAndValue[0].trim())) {
                Arrays.stream(nameAndValue[1].replace("'", "").split(",")).map(String::trim)
                        .filter(property -> !property.isEmpty() && !properties.contains(property)).forEach(properties::add);
            }
        }
        if (!properties.contains("source")) {
            properties.add("source");
        }
        return String.join(",", properties);
    }

    /**
     * Returns {@code true} if a {@code SHOW CHANGEFEED JOBS} description has the option
     * {@code virtual_columns = 'null'}.
     */
    static boolean changefeedSetsVirtualColumnsToNull(String description) {
        return setsVirtualColumnsToNull(changefeedOptions(description));
    }

    /**
     * Returns {@code true} if the changefeeds that the connector creates have the option
     * {@code virtual_columns = 'null'}, from a {@code cockroachdb.changefeed.option.virtual_columns} property
     * or from the list of {@code cockroachdb.changefeed.sink.options}.
     */
    boolean newChangefeedsSetVirtualColumnsToNull() {
        // In the order of the statement: CockroachDB uses the last value of an option that is given twice.
        final List<String> options = new ArrayList<>();
        if (changefeedSinkOptions != null) {
            options.addAll(sinkOptionTokens(changefeedSinkOptions));
        }
        options.addAll(changefeedOptionProperties);
        return setsVirtualColumnsToNull(options);
    }

    private static boolean setsVirtualColumnsToNull(List<String> options) {
        boolean setsToNull = false;
        for (String option : options) {
            if (VIRTUAL_COLUMNS.equals(sinkOptionName(option))) {
                final String[] nameAndValue = option.split("=", 2);
                setsToNull = nameAndValue.length == 2 && VIRTUAL_COLUMNS_NULL.equals(optionValue(nameAndValue[1]));
            }
        }
        return setsToNull;
    }

    /** The value of an option as it is written in SQL: {@code 'value'}, {@code e'value'} or {@code "value"}. */
    private static String optionValue(String written) {
        String value = written.trim();
        if (value.length() > 2 && "eE".indexOf(value.charAt(0)) >= 0 && value.charAt(1) == '\'') {
            value = value.substring(1);
        }
        final boolean quoted = value.length() >= 2
                && (value.startsWith("'") && value.endsWith("'") || value.startsWith("\"") && value.endsWith("\""));
        return quoted ? value.substring(1, value.length() - 1) : value;
    }

    /** The virtual computed columns in the primary key of a table as the connector captures it. */
    private List<String> virtualKeyColumnsOf(TableId tableId) {
        final Table table = schema == null ? null : schema.tableFor(tableId);
        if (table == null) {
            return List.of();
        }
        final Set<String> virtualColumns = schema.virtualColumnsOf(tableId);
        return table.primaryKeyColumnNames().stream().filter(virtualColumns::contains).collect(Collectors.toList());
    }

    /**
     * Refuses the changefeed option {@code virtual_columns = 'null'}, when the configuration sets it for the
     * changefeeds that the connector creates, for a table whose primary key has a virtual computed column: a
     * virtual column of the declared primary key, or the computed region of a {@code REGIONAL BY ROW} table.
     * By default a changefeed leaves a virtual column out of the row, and its message key has the value. With
     * the option the row has the column as {@code null} and the message key has no such column, so the
     * records of different rows would have the same key.
     */
    void checkVirtualKeyColumns(List<TableId> tables) {
        if (!newChangefeedsSetVirtualColumnsToNull()) {
            return;
        }
        for (TableId table : tables) {
            final List<String> columns = virtualKeyColumnsOf(table);
            if (!columns.isEmpty()) {
                throw new DebeziumException("The changefeed option virtual_columns = 'null' cannot be used for table " + table
                        + ", whose primary key has the virtual computed column(s) " + columns + ". " + NO_VALUE_FOR_VIRTUAL_KEY_COLUMN
                        + " Remove the property " + CockroachDBConnectorConfig.CHANGEFEED_OPTION_PREFIX + VIRTUAL_COLUMNS
                        + ", or the option in " + CockroachDBConnectorConfig.CHANGEFEED_SINK_OPTIONS.name() + ".");
            }
        }
    }

    /** Whether a changefeed began with an initial scan. */
    enum ScanAtStart {
        YES,
        NO,
        /**
         * The description of the job has no option about the initial scan: {@code ALTER CHANGEFEED} removes
         * it, and a changefeed that an operator created can have none.
         */
        UNKNOWN
    }

    /**
     * Returns what a {@code SHOW CHANGEFEED JOBS} description says about an initial scan at the start of
     * the changefeed: {@code initial_scan} with or without a value, or one of the options
     * {@code no_initial_scan} and {@code initial_scan_only}. A description without any of them says
     * nothing: {@code ALTER CHANGEFEED} removes them and keeps the cursor, so the description of a
     * changefeed that began with a scan can look like the one of a changefeed that was created with a
     * cursor and without such an option.
     */
    static ScanAtStart scanAtStartOf(String description) {
        for (String option : changefeedOptions(description)) {
            final String[] nameAndValue = option.split("=", 2);
            final String name = nameAndValue[0].trim();
            if ("no_initial_scan".equals(name)) {
                return ScanAtStart.NO;
            }
            if ("initial_scan_only".equals(name)) {
                return ScanAtStart.YES;
            }
            if ("initial_scan".equals(name)) {
                return nameAndValue.length == 2 && "no".equals(nameAndValue[1].replace("'", "").trim()) ? ScanAtStart.NO : ScanAtStart.YES;
            }
        }
        return ScanAtStart.UNKNOWN;
    }

    /**
     * Returns the {@code cursor} option of a {@code SHOW CHANGEFEED JOBS} description, or {@code null} if
     * the changefeed has no cursor or its cursor is not a decimal timestamp. {@code ALTER CHANGEFEED}
     * keeps the cursor in the description.
     */
    static BigDecimal changefeedCursor(String description) {
        for (String option : changefeedOptions(description)) {
            final String[] nameAndValue = option.split("=", 2);
            if (nameAndValue.length == 2 && "cursor".equals(nameAndValue[0].trim())) {
                final String value = nameAndValue[1].trim();
                final boolean quoted = value.length() >= 2 && value.startsWith("'") && value.endsWith("'");
                return parseDecimalTimestamp(quoted ? value.substring(1, value.length() - 1) : value);
            }
        }
        return null;
    }

    /** Returns the options listed inside {@code WITH OPTIONS (...)} of a {@code SHOW CHANGEFEED JOBS} description. */
    private static List<String> changefeedOptions(String description) {
        if (description == null) {
            return List.of();
        }
        // After the list of tables: the name of a table can have these words as well.
        int start = indexOutsideQuotedNames(description, "WITH OPTIONS (", 0);
        if (start < 0) {
            return List.of();
        }
        String options = description.substring(start + "WITH OPTIONS (".length());
        int end = options.lastIndexOf(')');
        if (end >= 0) {
            options = options.substring(0, end);
        }
        return splitOptions(options);
    }

    /**
     * Splits a changefeed option list at the commas that are not part of a quoted value. CockroachDB
     * writes a quote inside a value as a backslash escape, for example {@code e'it\'s'}.
     */
    private static List<String> splitOptions(String options) {
        final List<String> tokens = new ArrayList<>();
        final StringBuilder token = new StringBuilder();
        boolean quoted = false;
        for (int i = 0; i < options.length(); i++) {
            final char current = options.charAt(i);
            if (current == ',' && !quoted) {
                tokens.add(token.toString());
                token.setLength(0);
                continue;
            }
            token.append(current);
            if (current == '\'') {
                quoted = !quoted;
            }
            else if (current == '\\' && quoted && i + 1 < options.length()) {
                token.append(options.charAt(++i));
            }
        }
        if (!token.toString().trim().isEmpty()) {
            tokens.add(token.toString());
        }
        return tokens;
    }

    static boolean changefeedUsesEnrichedEnvelope(String description) {
        if (description == null) {
            return false;
        }
        return description.replaceAll("\\s+", "").contains("envelope='enriched'");
    }

    /**
     * Consumes changefeed events from all per-table Kafka topics in a single consumer.
     * Routes each event to the correct {@link TableId} based on the Kafka topic name.
     */
    private void consumeFromKafkaTopics(List<TableId> tables, CockroachDBOffsetContext offsetContext,
                                        ChangeEventSourceContext context)
            throws InterruptedException {
        List<String> topicNames = tables.stream()
                .map(this::buildTopicName)
                .collect(Collectors.toList());

        Properties props = new Properties();
        final String bootstrapServers = consumerBootstrapServers(config);
        if (bootstrapServers != null) {
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        }
        props.put(ConsumerConfig.GROUP_ID_CONFIG, config.getChangefeedKafkaConsumerGroupPrefix());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, config.getChangefeedKafkaAutoOffsetReset());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        applyConsumerSecurity(config, props);

        LOGGER.debug("Kafka consumer config: bootstrapServers={}, groupId={}, autoOffsetReset={}, pollTimeout={}ms, topics={}",
                props.get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG),
                config.getChangefeedKafkaConsumerGroupPrefix(),
                config.getChangefeedKafkaAutoOffsetReset(),
                config.getChangefeedKafkaPollTimeoutMs(),
                topicNames);

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            // On (re)assignment, resume each partition from the position persisted in the Debezium
            // offset. Without this the consumer never commits and resets to earliest on every restart,
            // re-reading and re-emitting the entire retained changefeed topic (dbz#2154). Partitions
            // with no stored position fall back to auto.offset.reset, preserving first-start behavior.
            consumer.subscribe(topicNames, new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    for (TopicPartition tp : partitions) {
                        Long stored = offsetContext.getConsumerOffset(kafkaConsumerOffsetKey(tp.topic(), tp.partition()));
                        if (stored != null) {
                            consumer.seek(tp, stored + 1);
                            LOGGER.info("Resuming {}: last committed offset {}, seeking to next offset {}",
                                    tp, stored, stored + 1);
                        }
                    }
                }
            });
            LOGGER.info("Consuming from {} Kafka topic(s): {}", topicNames.size(), topicNames);

            Duration pollInterval = Duration.ofMillis(config.getChangefeedPollIntervalMs());
            Metronome metronome = Metronome.sleeper(pollInterval, clock);
            int emptyPollCount = 0;
            boolean commitOffsetsToGroup = config.isChangefeedKafkaConsumerOffsetCommitEnabled();

            while (context.isRunning() && running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(config.getChangefeedKafkaPollTimeoutMs()));

                if (records.isEmpty()) {
                    emptyPollCount++;
                    if (emptyPollCount % 100 == 0) {
                        LOGGER.debug("No events received for {} consecutive polls", emptyPollCount);
                    }
                    // Emit heartbeat during idle periods to advance offsets
                    dispatcher.dispatchHeartbeatEventAlsoToIncrementalSnapshot(currentPartition, offsetContext);
                }
                else {
                    emptyPollCount = 0;
                    LOGGER.trace("Polled {} records from {} topic(s)", records.count(), topicNames.size());
                }

                Set<TopicPartition> polledPartitions = commitOffsetsToGroup ? new HashSet<>() : null;
                boolean holdBackLatest = isInitialOnly() && initialScanInProgress;
                for (ConsumerRecord<String, String> record : records) {
                    if (!context.isRunning()) {
                        break;
                    }
                    String consumerOffsetKey = kafkaConsumerOffsetKey(record.topic(), record.partition());
                    if (polledPartitions != null) {
                        polledPartitions.add(new TopicPartition(record.topic(), record.partition()));
                    }
                    String valueJson = record.value();
                    TableId table = null;
                    if (valueJson != null && !valueJson.trim().isEmpty()) {
                        table = resolveTableFromTopic(record.topic());
                        if (table == null) {
                            LOGGER.warn("Cannot resolve table for topic '{}', skipping event", record.topic());
                        }
                    }
                    if (holdBackLatest) {
                        // Dispatch the event held back so far and hold this one back instead, so the final
                        // event of the scan can carry the completed snapshot (see completeInitialOnlySnapshot).
                        dispatchPendingInitialOnlyEvent(offsetContext);
                        if (table != null) {
                            pendingInitialOnlyEvent = new PendingChangefeedEvent(record.key(), valueJson, table, consumerOffsetKey, record.offset());
                        }
                        else {
                            offsetContext.setConsumerOffset(consumerOffsetKey, record.offset());
                        }
                        continue;
                    }
                    // Record the consumed position so it is persisted in the Debezium offset (flushed
                    // by Connect after the dispatched events are produced) and a restart can resume here.
                    offsetContext.setConsumerOffset(consumerOffsetKey, record.offset());
                    if (table != null) {
                        processChangefeedEvent(record.key(), valueJson, table, offsetContext);
                    }
                }

                if (polledPartitions != null && !polledPartitions.isEmpty()) {
                    // Observability mirror only: the connector resumes from the Debezium offsets via the
                    // explicit seeks above, never from the group, so a failed commit must never fail the
                    // pipeline. Mirror the positions stored in the Debezium offset, which leave out a
                    // record that initial_only mode holds back until it is dispatched.
                    Map<TopicPartition, OffsetAndMetadata> positionsToMirror = dispatchedPositions(polledPartitions, offsetContext);
                    if (!positionsToMirror.isEmpty()) {
                        consumer.commitAsync(positionsToMirror, (offsets, exception) -> {
                            if (exception != null) {
                                LOGGER.debug("Failed to mirror consumer positions to the Kafka group: {}", exception.getMessage());
                            }
                        });
                    }
                }

                offsetActivityMonitorService.pulse(currentPartition, offsetContext);

                if (isInitialOnly()) {
                    if (initialScanInProgress && initialOnlyScanDelivered(consumer, topicNames)) {
                        completeInitialOnlySnapshot(offsetContext);
                        if (commitOffsetsToGroup) {
                            mirrorFinalPositionsToGroup(consumer, dispatchedPositions(consumer.assignment(), offsetContext));
                        }
                    }
                    if (!initialScanInProgress) {
                        LOGGER.info("Initial scan completed and snapshot.mode=initial_only, stopping connector");
                        running.set(false);
                        break;
                    }
                }
                else if (context.isRunning() && running.get()) {
                    checkChangefeedJobs(offsetContext);
                }

                metronome.pause();
            }

            LOGGER.debug("Stopped consuming from Kafka topics: {}", topicNames);
        }
        catch (InterruptedException e) {
            // The task is stopping.
            throw e;
        }
        catch (InterruptException e) {
            // The Kafka consumer reports the interruption of a stopping task with an exception of its own.
            throw new InterruptedException("Interrupted while reading the intermediate topics");
        }
        catch (Exception e) {
            LOGGER.error("Error consuming from Kafka topics {}: {}", topicNames, e.getMessage(), e);
            throw new RuntimeException("Failed to consume from Kafka topics " + topicNames,
                    e instanceof SQLException failure ? withColumnFamilyHint(failure) : e);
        }
    }

    /**
     * Builds the sink-agnostic consumer-offset key for a Kafka topic partition, used to persist and
     * resume the intermediate consumer position in the Debezium offset (see
     * {@link CockroachDBOffsetContext#CONSUMER_OFFSET_PREFIX}).
     */
    static String kafkaConsumerOffsetKey(String topic, int partition) {
        return topic + ":" + partition;
    }

    /**
     * Consumes a CockroachDB sinkless changefeed: runs {@code CREATE CHANGEFEED ... } without
     * {@code INTO} on a dedicated SQL connection and streams change events directly from the
     * resulting {@link ResultSet}, with no intermediate Kafka cluster. Each row's {@code value}
     * column is the same enriched JSON the kafka path receives, so it is handed to the shared
     * {@link #processChangefeedEvent} pipeline (parse, dedup, schema refresh, dispatch, and
     * resolved-timestamp offset advancement) unchanged.
     */
    private void consumeSinkless(List<TableId> tables, CockroachDBOffsetContext offsetContext,
                                 ChangeEventSourceContext context, boolean hasPriorOffset)
            throws InterruptedException {
        LOGGER.info("Starting sinkless changefeed for {} table(s) (streaming over SQL, no intermediate Kafka)", tables.size());

        // The streaming query holds its connection open indefinitely, so it must use a dedicated
        // connection separate from the schema-refresh connection opened in execute().
        try (CockroachDBConnection streamConnection = new CockroachDBConnection(config)) {
            streamConnection.connect();
            Connection jdbc = streamConnection.connection();
            // A sinkless changefeed must stream over a server-side cursor: pgjdbc only enables that
            // when autoCommit is false and a fetch size is set. CockroachDB treats CREATE CHANGEFEED
            // as DDL and, by default (the autocommit_before_ddl session setting), auto-commits the
            // surrounding transaction before running it, which tears the cursor down mid-execute and
            // closes the connection (EOFException). Disabling autocommit_before_ddl on this session
            // lets the changefeed run inside pgjdbc's transaction so the cursor streams. See
            // CockroachDB issue #85436.
            // The changefeed returns the key and the value of an event as BYTES, in the form of the session
            // setting bytea_output. The driver reads the forms hex and escape. A role, a database or
            // database.initial.statements can set base64, which the driver hands on as it is.
            try (Statement init = jdbc.createStatement()) {
                init.execute("SET autocommit_before_ddl = false");
                init.execute(SINKLESS_BYTES_FORM);
            }
            jdbc.setAutoCommit(false);
            try (Statement stmt = jdbc.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
                // Fetch one row at a time. The change stream is unbounded and CockroachDB does not
                // return a partial cursor batch, so any fetch size greater than one would withhold
                // events until that many rows accumulated, which is unacceptable latency for CDC.
                // Row-at-a-time delivers each change (and each resolved timestamp) as soon as
                // CockroachDB emits it. This is independent of cockroachdb.changefeed.batch.size,
                // which governs the kafka-mode consumer poll, not the SQL cursor.
                stmt.setFetchSize(1);
                streamSinkless(stmt, jdbc, tables, offsetContext, () -> context.isRunning() && running.get(), hasPriorOffset);
            }
            LOGGER.debug("Stopped sinkless changefeed consumption");
        }
        catch (SQLException e) {
            // On shutdown the dedicated streaming connection is closed out from under the open
            // cursor, which surfaces here as an I/O error ("sending to the backend" / EOF). That is
            // the expected way a never-ending changefeed read ends, not a failure, so do not escalate
            // it when the source is already stopping.
            if (!context.isRunning() || !running.get()) {
                LOGGER.info("Sinkless changefeed consumption stopped during shutdown");
                return;
            }
            LOGGER.error("Error in sinkless changefeed consumption: {}", e.getMessage(), e);
            final SQLException failure = withColumnFamilyHint(e);
            throw new RuntimeException("Failed to stream sinkless changefeed from CockroachDB: " + failure.getMessage(), failure);
        }
    }

    /**
     * Runs the sinkless changefeed on the statement of the streaming connection and processes its events
     * until the source stops or the changefeed ends.
     * <p>The changefeed can end with the error for data that is older than the garbage collection
     * threshold after it has delivered rows, where {@link #executeSinklessChangefeed} cannot handle it:
     * <ul>
     * <li>While it streams from a cursor, because the connector fell behind, or because CockroachDB
     * accepted a stored cursor that only some of the ranges still cover. A restart would start at the
     * same cursor and end the same way, so {@code snapshot.mode=when_needed} scans again right here.</li>
     * <li>During the initial scan, which reads the tables as of its start. A sinkless changefeed has no
     * job that would protect that data. A new scan would begin again and end the same way, so the task
     * stops in every snapshot mode. A statement that is rejected before it has returned a row has not
     * scanned anything: that is the rejection of its cursor.</li>
     * </ul>
     */
    void streamSinkless(Statement stmt, Connection jdbc, List<TableId> tables, CockroachDBOffsetContext offsetContext,
                        BooleanSupplier keepsRunning, boolean hasPriorOffset)
            throws SQLException, InterruptedException {
        Map<String, TableId> tablesBySchemaAndName = new HashMap<>();
        for (TableId table : tables) {
            tablesBySchemaAndName.put(table.schema() + "." + table.table(), table);
        }
        String cursor = offsetContext.getCursor();
        boolean resumes = hasPriorOffset;
        int scansAfterAnExpiredCursor = 0;
        while (true) {
            // Whether this statement starts with an initial scan decides what its failure means.
            initialScanInProgress = isInitialScan(config.getInitialScanForSnapshotMode(resumes));
            boolean rowsReturned = false;
            try (ResultSet rs = executeSinklessChangefeed(stmt, jdbc, tables, cursor, resumes)) {
                initializeSnapshotLifecycle(tables, offsetContext);
                while (keepsRunning.getAsBoolean() && rs.next()) {
                    rowsReturned = true;
                    String valueJson = readChangefeedValue(rs);
                    if (valueJson == null || valueJson.trim().isEmpty()) {
                        continue;
                    }
                    String keyJson = readChangefeedKey(rs);
                    TableId table = resolveTableFromSource(valueJson, tablesBySchemaAndName);
                    if (isInitialOnly() && initialScanInProgress) {
                        // Hold back the latest event so the final event of the scan can carry the
                        // completed snapshot (see completeInitialOnlySnapshot).
                        dispatchPendingInitialOnlyEvent(offsetContext);
                        pendingInitialOnlyEvent = new PendingChangefeedEvent(keyJson, valueJson, table, null, 0L);
                    }
                    else {
                        // Resolved-timestamp rows carry no table; processChangefeedEvent handles
                        // them by their "resolved" field regardless of the table argument.
                        processChangefeedEvent(keyJson, valueJson, table, offsetContext);
                    }

                    offsetActivityMonitorService.pulse(currentPartition, offsetContext);
                }
                // CockroachDB ends a sinkless initial_scan='only' changefeed normally only once it has
                // delivered the whole scan. When a node fails or drains mid-scan, it either re-plans
                // the scan and still delivers every row, or fails the statement, which reaches this
                // code as an SQLException rather than as the end of the result set. A result set
                // that ends while the connector is running is therefore the end of the scan.
                if (isInitialOnly() && initialScanInProgress && keepsRunning.getAsBoolean()) {
                    completeInitialOnlySnapshot(offsetContext);
                }
                if (isInitialOnly() && !initialScanInProgress) {
                    LOGGER.info("Initial scan completed and snapshot.mode=initial_only, stopping connector");
                    running.set(false);
                }
                return;
            }
            catch (SQLException e) {
                if (!keepsRunning.getAsBoolean()) {
                    throw e;
                }
                if (initialScanInProgress && rowsReturned && isCursorTooOld(e)) {
                    throw scanOvertakenByGarbageCollection(e);
                }
                // A statement that began with a scan is not answered with another scan. It was rejected before
                // it returned a row, or it failed for another reason.
                if (initialScanInProgress || !shouldRecoverFromInvalidCursor(e, true)) {
                    // The changefeed ran from the cursor in the offsets, which a restart would use again.
                    final String reached = offsetContext.getCursor();
                    final boolean hasCursor = reached != null && !reached.isEmpty() && !CockroachDBOffsetContext.CURSOR_INITIAL.equals(reached)
                            && !CockroachDBOffsetContext.CURSOR_NOW.equals(reached);
                    throw hasCursor ? withSnapshotModeHint(e) : e;
                }
                scansAfterAnExpiredCursor++;
                LOGGER.warn("The sinkless changefeed ended because CockroachDB no longer has the changes since its cursor, and "
                        + "snapshot.mode=when_needed is configured. Starting again with an initial scan (scan number {} of this kind "
                        + "since the task started). Existing rows will be re-read and duplicate events can be emitted. Deletes that "
                        + "occurred since the cursor cannot be recovered by the scan and will be lost. A connector that reads more "
                        + "slowly than the garbage collection moves on ends up here again: raise gc.ttlseconds of the captured "
                        + "tables, or remove what slows the connector down. CockroachDB error: {}", scansAfterAnExpiredCursor, e.getMessage());
                jdbc.rollback();
                cursor = null;
                resumes = false;
            }
        }
    }

    /**
     * The failure of an initial scan whose data CockroachDB has garbage-collected before the scan was
     * through. The error of CockroachDB is attached as a suppressed exception and not as the cause: the
     * error handler retries after an SQL error, and no retry can fix this one.
     */
    private static DebeziumException scanOvertakenByGarbageCollection(SQLException failure) {
        final DebeziumException stop = new DebeziumException("The initial scan of the sinkless changefeed ended before it had read "
                + "all rows, because CockroachDB has garbage-collected the data as of the start of the scan: " + failure.getMessage()
                + ". A scan that starts again would end the same way. Raise gc.ttlseconds of the captured tables above the time "
                + "that the scan takes, and restart the connector.");
        stop.addSuppressed(failure);
        return stop;
    }

    /**
     * Executes the sinkless streaming query and retries it once from a fresh initial scan when a
     * stored cursor is rejected under {@code snapshot.mode=when_needed}. The failed statement
     * aborts pgjdbc's explicit transaction, so it must be rolled back before the retry.
     */
    ResultSet executeSinklessChangefeed(Statement stmt, Connection connection, List<TableId> tables,
                                        String cursor, boolean hasPriorOffset)
            throws SQLException {
        final String startCursor = needsScanCursor(cursor, hasPriorOffset) ? CockroachDBConnection.clusterTimestamp(connection) : cursor;
        String query = buildSinklessChangefeedQuery(tables, startCursor, hasPriorOffset);
        LOGGER.debug("Sinkless changefeed query: {}", query);
        try {
            final ResultSet rs = stmt.executeQuery(query);
            if (!hasPriorOffset || !isTimestampCursor(cursor)) {
                changefeedStartedWithoutCursor();
            }
            recordScanTimestamp(tables, startCursor);
            return rs;
        }
        catch (SQLException e) {
            if (!shouldRecoverFromInvalidCursor(e, hasPriorOffset)) {
                throw hasPriorOffset && cursor != null ? withPrivilegeHint(withSnapshotModeHint(e)) : e;
            }
            logInvalidCursorRecovery(e);
            connection.rollback();
            initialScanInProgress = true;
            final String recoveryCursor = needsScanCursor(null, false) ? CockroachDBConnection.clusterTimestamp(connection) : null;
            String recoveryQuery = buildSinklessChangefeedQuery(tables, recoveryCursor, false);
            LOGGER.debug("Invalid-cursor recovery sinkless query: {}", recoveryQuery);
            final ResultSet rs = stmt.executeQuery(recoveryQuery);
            changefeedStartedWithoutCursor();
            recordScanTimestamp(tables, recoveryCursor);
            return rs;
        }
    }

    /** What the operator can do when CockroachDB no longer covers the cursor of the changefeed. */
    private static final String SNAPSHOT_MODE_HINT = "Reconfigure the connector to use the snapshot mode when_needed, which starts again "
            + "with an initial scan in this case.";

    /**
     * Adds to the error with which CockroachDB rejects the cursor of a changefeed what the operator can
     * do about it, like the other connectors do when the stored position is no longer available: for a
     * cursor that is older than the garbage collection threshold, and for a cursor that is older than a
     * table of the changefeed. No retry at the same cursor can fix either. Other errors, and these in the
     * snapshot mode that scans again, are returned as they are.
     */
    private SQLException withSnapshotModeHint(SQLException failure) {
        if (config.getSnapshotMode() == CockroachDBConnectorConfig.SnapshotMode.WHEN_NEEDED || failure.getMessage() == null
                || failure.getMessage().contains(SNAPSHOT_MODE_HINT)) {
            return failure;
        }
        if (isCursorTooOld(failure)) {
            return new SQLException(failure.getMessage() + ". CockroachDB no longer has the changes since the cursor of the changefeed. "
                    + SNAPSHOT_MODE_HINT, failure.getSQLState(), failure);
        }
        if (isTableNewerThanCursorMessage(failure.getMessage())) {
            return new SQLException(failure.getMessage() + ". A table of the changefeed did not exist at the cursor of the changefeed. "
                    + "Exclude the table until the connector has stored a later cursor. " + SNAPSHOT_MODE_HINT, failure.getSQLState(), failure);
        }
        return failure;
    }

    /**
     * Adds to the error with which CockroachDB rejects or ends a changefeed because of the column families of a
     * table that the connector cannot capture such a table. The error for a changefeed that is created names
     * the option {@code split_column_families}, which the connector does not pass on. Other errors are
     * returned as they are.
     */
    SQLException withColumnFamilyHint(SQLException failure) {
        final String message = failure.getMessage();
        if (!isColumnFamilyError(message) || message.contains(COLUMN_FAMILY_HINT)) {
            return failure;
        }
        return new SQLException(message + (message.endsWith(".") ? " " : ". ") + COLUMN_FAMILY_HINT, failure.getSQLState(), failure);
    }

    private boolean isColumnFamilyError(String message) {
        if (message == null) {
            return false;
        }
        final String normalized = message.toLowerCase(Locale.ROOT);
        return normalized.contains(MULTIPLE_COLUMN_FAMILIES_TEXT) || normalized.contains(COLUMN_FAMILY_ADDED_TEXT);
    }

    /** What the operator has to know when CockroachDB denies a changefeed at a cursor to a user that has the privilege. */
    private static final String PRIVILEGE_HINT = "CockroachDB checks the privilege as of the cursor of the changefeed. A privilege that "
            + "was granted after the cursor does not count there.";

    /**
     * Adds to the error for a missing changefeed privilege on the tables, when the changefeed starts at a
     * cursor, that CockroachDB checks the privilege as of the cursor. The error itself names only the
     * privilege, which the user can have by now. Other errors are returned as they are.
     */
    private static SQLException withPrivilegeHint(SQLException failure) {
        final String message = failure.getMessage();
        if (!"42501".equals(failure.getSQLState()) || message == null || !message.toLowerCase(Locale.ROOT).contains("on all target tables")
                || message.contains(PRIVILEGE_HINT)) {
            return failure;
        }
        return new SQLException(message + ". " + PRIVILEGE_HINT, failure.getSQLState(), failure);
    }

    private static boolean isCursorTooOld(SQLException exception) {
        for (Throwable current = exception; current != null; current = current.getCause()) {
            if (current.getMessage() != null && current.getMessage().toLowerCase(Locale.ROOT).contains("must be after replica gc threshold")) {
                return true;
            }
        }
        return false;
    }

    private boolean shouldRecoverFromInvalidCursor(SQLException exception, boolean hasPriorOffset) {
        return hasPriorOffset
                && config.getSnapshotMode() == CockroachDBConnectorConfig.SnapshotMode.WHEN_NEEDED
                && isInvalidCursorRejection(exception);
    }

    private void logInvalidCursorRecovery(SQLException exception) {
        LOGGER.warn("CockroachDB rejected the stored changefeed cursor while snapshot.mode=when_needed is configured. "
                + "Retrying once without the cursor and with an initial scan. Existing rows will be re-read and "
                + "duplicate events can be emitted. Deletes that occurred while the connector was offline cannot "
                + "be recovered by this snapshot and will be lost. CockroachDB error: {}", exception.getMessage());
    }

    /**
     * Recognizes only CockroachDB's specific historical-cursor failures. General undefined-table,
     * connectivity, authorization, and syntax failures deliberately do not match.
     */
    static boolean isInvalidCursorRejection(SQLException exception) {
        for (SQLException current = exception; current != null; current = current.getNextException()) {
            if (isInvalidCursorMessage(current.getMessage())) {
                return true;
            }
        }
        for (Throwable current = exception.getCause(); current != null; current = current.getCause()) {
            if (isInvalidCursorMessage(current.getMessage())) {
                return true;
            }
        }
        return false;
    }

    private static boolean isInvalidCursorMessage(String message) {
        if (message == null) {
            return false;
        }
        return isTableNewerThanCursorMessage(message) || message.toLowerCase(Locale.ROOT).contains("must be after replica gc threshold");
    }

    /**
     * Returns {@code true} for the error with which CockroachDB rejects a changefeed whose cursor is older
     * than one of its tables. CockroachDB adds the hint about the cursor to every failure to look the
     * tables up at a cursor, also to one that passes, for example when the lookup is interrupted. Only
     * together with the table that does not exist does it say that the cursor is too early.
     */
    static boolean isTableNewerThanCursorMessage(String message) {
        if (message == null) {
            return false;
        }
        final String normalized = message.toLowerCase(Locale.ROOT);
        return normalized.contains("do the targets exist at the specified cursor time") && normalized.contains("does not exist");
    }

    /**
     * Reads the changefeed {@code value} column. CockroachDB returns it as BYTES, so prefer
     * {@code getBytes} and decode UTF-8, falling back to {@code getString}.
     */
    private static String readChangefeedKey(ResultSet rs) throws SQLException {
        try {
            byte[] bytes = rs.getBytes("key");
            if (bytes != null) {
                return new String(bytes, StandardCharsets.UTF_8);
            }
            return rs.getString("key");
        }
        catch (SQLException e) {
            // Resolved-timestamp rows and older server versions may not expose a key column.
            return null;
        }
    }

    private static String readChangefeedValue(ResultSet rs) throws SQLException {
        byte[] bytes = rs.getBytes("value");
        if (bytes != null) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return rs.getString("value");
    }

    /**
     * Resolves the {@link TableId} for a sinkless changefeed row from the event's enriched
     * {@code source} block ({@code schema_name} + {@code table_name}), which is schema-qualified so
     * same-named tables in different schemas route correctly. Returns null for rows without a usable
     * source (for example resolved-timestamp rows), which the caller passes through harmlessly.
     */
    TableId resolveTableFromSource(String valueJson, Map<String, TableId> tablesBySchemaAndName) {
        try {
            JsonNode payload = resolvePayload(objectMapper.readTree(valueJson));
            JsonNode source = payload.path("source");
            String schema = source.path("schema_name").asText(null);
            String table = source.path("table_name").asText(null);
            if (schema != null && table != null) {
                return tablesBySchemaAndName.get(schema + "." + table);
            }
        }
        catch (Exception e) {
            LOGGER.debug("Could not resolve table from sinkless event source block: {}", e.getMessage());
        }
        return null;
    }

    /**
     * Resolves the {@link TableId} for a Kafka topic using the pre-built mapping.
     * Falls back to parsing the topic name if no exact match is found.
     */
    private TableId resolveTableFromTopic(String topic) {
        TableId table = topicToTableMap.get(topic);
        if (table != null) {
            return table;
        }

        // Fallback: parse topic name (format: prefix.database.schema.table)
        String[] parts = topic.split("\\.");
        if (parts.length >= 3) {
            String schemaName = parts[parts.length - 2];
            String tableName = parts[parts.length - 1];
            for (TableId candidate : topicToTableMap.values()) {
                if (candidate.table().equals(tableName) && candidate.schema().equals(schemaName)) {
                    LOGGER.debug("Resolved table {} from topic {} via fallback parsing", candidate, topic);
                    topicToTableMap.put(topic, candidate);
                    return candidate;
                }
            }
        }

        return null;
    }

    /**
     * Processes a single changefeed event (regardless of sink type).
     * Handles deduplication, resolved-timestamp filtering, and dispatching.
     */
    void processChangefeedEvent(String keyJson, String valueJson, TableId table,
                                CockroachDBOffsetContext offsetContext)
            throws InterruptedException {
        if (valueJson == null || valueJson.trim().isEmpty()) {
            return;
        }

        try {
            JsonNode jsonNode = objectMapper.readTree(valueJson);

            if (jsonNode != null && jsonNode.has("resolved")) {
                String resolvedTs = jsonNode.get("resolved").asText();
                if (initialScanInProgress) {
                    initialScanInProgress = false;
                    LOGGER.info("Initial scan completed (first resolved timestamp received: {})", resolvedTs);
                    // The backfill is done: clear source.snapshot, mark snapshot_completed, and update
                    // the JMX snapshot metrics so all snapshot surfaces agree (matching other connectors).
                    offsetContext.markSnapshotRecord(SnapshotRecord.FALSE);
                    offsetContext.preSnapshotCompletion();
                    if (snapshotProgressListener != null && currentPartition != null) {
                        try {
                            snapshotProgressListener.snapshotCompleted(currentPartition);
                        }
                        catch (Exception e) {
                            LOGGER.warn("Snapshot metrics completion notification failed: {}", e.getMessage());
                        }
                    }
                }

                // The scan of a table whose changefeed started with one has ended as well.
                tablesInScan.remove(table);

                // Update offset with the resolved timestamp so offsets advance. With more than one
                // changefeed, that is the timestamp that all of them have reached.
                final String cursor = config.isSinklessChangefeed() ? resolvedTs : resolvedTimestamps.advance(table, resolvedTs);
                if (cursor == null) {
                    LOGGER.debug("Received resolved timestamp: {}. The cursor advances once every table has delivered one", resolvedTs);
                }
                else {
                    if (!config.isSinklessChangefeed() && isEarlierThan(cursor, offsetContext.getCursor())) {
                        // What the connector has read of every table since this start is behind the stored
                        // cursor: a changefeed is behind it, or the connector had read the partitions of a
                        // topic to different points, or a changefeed sent older resolved timestamps again. The
                        // cursor moves back, and the tables that are ahead of it keep how far they have come.
                        LOGGER.info("The resolved timestamp that the connector has read for every table, {}, is earlier than the "
                                + "stored cursor {}. The cursor moves back to it.", cursor, offsetContext.getCursor());
                        rememberStartsLaterThan(cursor, offsetContext);
                    }
                    offsetContext.setCursor(cursor);
                    // The events that follow carry it as source.resolved_ts (debezium/dbz#3270).
                    offsetContext.setResolvedTimestamp(cursor);
                    // From here on a changefeed can start at the cursor also for a table that was ahead of it.
                    offsetContext.removeChangefeedStartsUpTo(cursor);
                    LOGGER.debug("Received resolved timestamp: {}, cursor set to {}", resolvedTs, cursor);
                }
                offsetContext.setTimestamp(parseResolvedTimestamp(resolvedTs));

                // A chunk that the incremental snapshot had read before a changefeed without a cursor started
                // is read again now (see changefeedStartedWithoutCursor).
                final CockroachDBSignalBasedIncrementalSnapshotChangeEventSource snapshot = incrementalSnapshot();
                if (snapshot != null) {
                    snapshot.resolvedTimestampArrived(currentPartition, offsetContext);
                }

                // Dispatch heartbeat to commit the advanced offset
                dispatcher.dispatchHeartbeatEventAlsoToIncrementalSnapshot(currentPartition, offsetContext);
                return;
            }

            final String eventId = createEventId(table, jsonNode, keyJson);
            final String rowId = rowId(table, keyJson);
            if (isCopyOfLastEvent(rowId, eventId)) {
                LOGGER.debug("Skipping an event that was delivered again: {}", eventId);
                return;
            }

            LOGGER.debug("Processing changefeed event for table {}", table);

            JsonNode payloadNode = resolvePayload(jsonNode);
            Envelope.Operation operation = extractOperation(table, payloadNode);
            JsonNode afterNode = payloadNode.path("after");
            JsonNode beforeNode = payloadNode.path("before");

            // Before the definition: one that is read in between is then no older than this says.
            final CockroachDBSchema.DefinitionRead definitionRead = schema.definitionReadOf(table);
            Table tableObj = schema.tableFor(table);
            if (tableObj == null) {
                throw new IllegalStateException("No schema found for table " + table);
            }

            // Detect schema changes by comparing event fields against registered columns.
            // Deletes carry {@code after: null} (and no before without the diff option), and
            // a null row image says nothing about the schema, so it must not be read as
            // "every column absent" and trigger a refresh per delete (debezium/dbz#2322).
            JsonNode dataNode = !afterNode.isMissingNode() && !afterNode.isNull() ? afterNode : beforeNode;
            if (dataNode != null && !dataNode.isMissingNode() && !dataNode.isNull()) {
                final Table read = definitionFor(table, tableObj, definitionRead, payloadNode, dataNode);
                if (read != null && !read.equals(tableObj)) {
                    definitionChanged(table, offsetContext);
                }
                tableObj = read;
            }

            // The changefeed message key carries the primary key columns for every event,
            // including deletes that have no before image.
            JsonNode keyNode = null;
            if (keyJson != null && !keyJson.trim().isEmpty()) {
                keyNode = columnsOfMessageKey(objectMapper.readTree(keyJson));
                if (keyNode != null && keyNode.isArray()) {
                    keyNode = CockroachDBChangeRecordEmitter.keyByColumnName(keyNode, schema.messageKeyColumnsOf(table));
                }
            }

            // Record the event's collection on the offset context so the source block carries
            // schema and table (debezium/dbz#2432), and the time of the event (debezium/dbz#2925): the time
            // of the row's change when the changefeed sends one, or else the time of the last resolved
            // timestamp.
            final Instant changed = timeOfRow(payloadNode, operation);
            offsetContext.event(table, changed != null ? changed : offsetContext.getTimestamp());
            // Carry the row's own commit timestamp as source.ts_hlc (debezium/dbz#2919). It is
            // set, or cleared, for every event so one row's value never leaks onto the next. The
            // updated option that the connector adds to every changefeed serves the connector
            // itself (see isScanRow, createEventId and timeOfRow), so its timestamp is not emitted
            // as source.ts_hlc unless the configuration asks for one.
            offsetContext.setHlc(isRowTimestampRequested() ? extractHlc(payloadNode) : null);

            CockroachDBChangeRecordEmitter emitter = new CockroachDBChangeRecordEmitter(
                    currentPartition, offsetContext, clock, config, tableObj, operation,
                    afterNode.isMissingNode() ? null : afterNode,
                    beforeNode.isMissingNode() ? null : beforeNode,
                    keyNode);

            // The source block marks a record as a snapshot record exactly when it is a row of the initial
            // scan. The marker that is set for the scan phase is right for scan rows during the phase and
            // for changes after it. A change that arrives during the scan phase, and a scan row that
            // arrives after it, get their own marker for the dispatch (debezium/dbz#3142).
            final boolean scanRow = operation == Envelope.Operation.READ;
            final boolean scanPhase = initialScanInProgress;
            if (scanRow != scanPhase) {
                offsetContext.markSnapshotRecord(scanRow ? SnapshotRecord.TRUE : SnapshotRecord.FALSE);
            }
            try {
                LOGGER.debug("Dispatching {} event for table {}", operation, table);
                dispatcher.dispatchDataChangeEvent(currentPartition, table, emitter);
            }
            finally {
                if (scanRow != scanPhase) {
                    offsetContext.markSnapshotRecord(scanPhase ? SnapshotRecord.TRUE : SnapshotRecord.FALSE);
                }
            }
            // Only now: an event that was skipped or that failed must not make its copy look processed.
            rememberDispatched(rowId, eventId);
        }
        catch (InterruptedException e) {
            // The task is stopping.
            throw e;
        }
        catch (DebeziumException | ConnectException e) {
            // The dispatcher reports the interruption of a stopping task, for example while it waits for
            // room in the queue, like an event that it cannot process.
            if (isCausedByInterruption(e)) {
                throw new InterruptedException("Interrupted while dispatching a changefeed event");
            }
            // Deliberate failures: a schema refresh that failed after reconnect, or the answer of the
            // dispatcher to an event that it cannot process while
            // event.processing.failure.handling.mode is fail. Propagate so the task stops, and the
            // event is read again after a restart instead of being skipped.
            throw e;
        }
        catch (Exception e) {
            handleEventProcessingFailure(table, e);
        }
    }

    private static boolean isCausedByInterruption(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof InterruptedException || cause instanceof InterruptException) {
                return true;
            }
        }
        return false;
    }

    /**
     * Applies {@code event.processing.failure.handling.mode} to an event that the connector cannot
     * process, like the dispatcher does for the events that it cannot process. With the default,
     * {@code fail}, the task stops. The event is not skipped: it is read again after a restart.
     */
    private void handleEventProcessingFailure(TableId table, Exception failure) {
        switch (config.getEventProcessingFailureHandlingMode()) {
            case FAIL:
                // The failure is attached as a suppressed exception, not as the cause. The error handler
                // takes an I/O exception anywhere in the cause chain for a communication problem and
                // restarts the task. A JSON parsing error is an I/O exception, and a restart would fail
                // on the same event again.
                final DebeziumException stop = new DebeziumException("Error processing changefeed event for table " + table + ": " + failure
                        + ". Set " + CommonConnectorConfig.EVENT_PROCESSING_FAILURE_HANDLING_MODE.name()
                        + " to warn or skip to continue without such an event.");
                stop.addSuppressed(failure);
                throw stop;
            case WARN:
                LOGGER.warn("Error processing changefeed event for table {}, skipping the event: {}", table, failure.getMessage(), failure);
                break;
            default:
                LOGGER.debug("Error processing changefeed event for table {}, skipping the event: {}", table, failure.getMessage(), failure);
                break;
        }
    }

    /**
     * Returns {@code true} if the event is a copy of the event that was dispatched last for its row.
     * <p>CockroachDB delivers changefeed events at least once: after a retry, a pause, or a restart of
     * the changefeed it emits again what it emitted since its last checkpoint, for every row in the
     * order of the changes. Only a copy of the last event of a row is dropped. When a row changed
     * more than once since the checkpoint, its events are all emitted again, in their order, so the last
     * event that the connector emits for a row is always the last one that CockroachDB delivered for
     * it. Dropping every event that was seen before would not guarantee that: if the older of two
     * events of a row was no longer remembered and the newer one was, the older one would be emitted
     * after the newer one (debezium/dbz#2927).
     */
    boolean isCopyOfLastEvent(String rowId, String eventId) {
        return eventId != null && eventId.equals(lastEventOfRow.get(rowId));
    }

    /** Remembers the event as the last one that was dispatched for its row. */
    void rememberDispatched(String rowId, String eventId) {
        if (eventId != null) {
            lastEventOfRow.put(rowId, eventId);
        }
    }

    /** Identifies the row of an event by its table and its message key. */
    static String rowId(TableId table, String keyJson) {
        return table.identifier() + ":" + (keyJson == null ? "" : keyJson.trim());
    }

    /**
     * Creates the identifier that tells whether two events are copies of each other.
     * <p>The copies of an event that CockroachDB delivers more than once are identical except for the
     * top-level {@code ts_ns}, the time at which the changefeed processed the message, and the node
     * that emitted them. So the identifier is built from what stays the same: the table, the
     * operation, the message key, the timestamp that the changefeed assigned to the row (the
     * {@code updated} timestamp, or else the MVCC timestamp), and a digest of the row images
     * (debezium/dbz#2927). The row images are part of it so that two events that share all the rest but
     * carry different data are never taken for copies of each other.
     * <p>The connector creates its changefeeds with the {@code updated} option. For a reused changefeed
     * that has neither timestamp, the identifier falls back to the processing time, which only
     * recognizes a message that is read twice.
     * <p>The table identity is taken from the {@link TableId} (derived from the Kafka topic the event
     * arrived on), not from the message body: the changefeed {@code source.table_name} field is
     * unqualified, so same-named tables in different schemas would otherwise collide. The message key
     * tells apart different rows that were changed in the same transaction and share a timestamp
     * (debezium/dbz#2283). A missing key degrades to the remaining parts.
     */
    static String createEventId(TableId table, JsonNode jsonNode, String keyJson) {
        try {
            JsonNode payloadNode = resolvePayload(jsonNode);
            String operation = payloadNode.path("op").asText("");
            String rowKey = keyJson == null ? "" : keyJson.trim();
            final String rowTimestamp = extractRowTimestamp(payloadNode);
            if (rowTimestamp == null) {
                String timestamp = payloadNode.path("ts_ns").asText("");
                return table.identifier() + ":" + operation + ":" + timestamp + ":" + rowKey;
            }
            return table.identifier() + ":" + operation + ":" + rowTimestamp + ":" + rowKey + ":" + digestOfRowImages(payloadNode);
        }
        catch (Exception e) {
            return null;
        }
    }

    /**
     * Returns the timestamp that the changefeed assigned to the row of an event: the {@code updated}
     * timestamp ({@code source.ts_hlc}) or else the MVCC timestamp. Returns {@code null} if the event
     * carries neither.
     */
    private static String extractRowTimestamp(JsonNode payloadNode) {
        final JsonNode source = payloadNode.path("source");
        for (String field : new String[]{ "ts_hlc", "mvcc_timestamp" }) {
            final JsonNode value = source.path(field);
            if (value.isValueNode() && !value.isNull() && !value.asText().isEmpty()) {
                return value.asText();
            }
        }
        return null;
    }

    /**
     * Returns the time of the row of an event (debezium/dbz#2925), or {@code null} if the event carries none
     * that can be read. The timestamp of the {@code updated} option comes first: it is the commit timestamp of a
     * change and the timestamp of the scan for a row of an initial scan. A change without it has the MVCC
     * timestamp of its row, which is its commit timestamp as well. The MVCC timestamp of a row of a scan is the
     * time at which the row was written, and that is not the time of the event, so it is not taken.
     */
    static Instant timeOfRow(JsonNode payloadNode, Envelope.Operation operation) {
        final JsonNode source = payloadNode.path("source");
        final Instant updated = wallTimeOf(source.path("ts_hlc"));
        if (updated != null || operation == Envelope.Operation.READ) {
            return updated;
        }
        return wallTimeOf(source.path("mvcc_timestamp"));
    }

    /** Returns the wall time of a CockroachDB timestamp, or {@code null} if the value is not such a timestamp. */
    private static Instant wallTimeOf(JsonNode timestampNode) {
        if (!timestampNode.isValueNode() || timestampNode.isNull()) {
            return null;
        }
        final BigDecimal timestamp = parseDecimalTimestamp(timestampNode.asText());
        // The bounds are checked by comparison, because the conversion below would expand a large exponent.
        if (timestamp == null || timestamp.compareTo(BigDecimal.ONE) < 0 || timestamp.compareTo(MAX_WALL_TIME_NANOS) > 0) {
            return null;
        }
        // The integer part of a CockroachDB timestamp is the wall time in nanoseconds.
        final long wallTimeNanos = timestamp.toBigInteger().longValueExact();
        return Instant.ofEpochSecond(wallTimeNanos / 1_000_000_000L, wallTimeNanos % 1_000_000_000L);
    }

    private static String digestOfRowImages(JsonNode payloadNode) throws NoSuchAlgorithmException {
        final MessageDigest digest = MessageDigest.getInstance("SHA-256");
        digest.update(payloadNode.path("after").toString().getBytes(StandardCharsets.UTF_8));
        digest.update((byte) 0);
        digest.update(payloadNode.path("before").toString().getBytes(StandardCharsets.UTF_8));
        return Base64.getEncoder().withoutPadding().encodeToString(digest.digest());
    }

    /**
     * Returns the commit timestamp of a change event as a hybrid logical clock string, or
     * {@code null} if the event carries none. With the enriched envelope and
     * {@code enriched_properties=source}, CockroachDB puts {@code mvcc_timestamp} (from the
     * {@code mvcc_timestamp} option, present on every event including initial scan rows) and
     * {@code ts_hlc} (from the {@code updated} option, the scan time for initial scan rows) in the
     * payload's {@code source} block. {@code mvcc_timestamp} is preferred.
     */
    static String extractHlc(JsonNode payloadNode) {
        JsonNode source = payloadNode.path("source");
        for (String field : new String[]{ "mvcc_timestamp", "ts_hlc" }) {
            JsonNode value = source.path(field);
            if (value.isValueNode() && !value.isNull() && !value.asText().isEmpty()) {
                return value.asText();
            }
        }
        return null;
    }

    /**
     * Returns the columns of a changefeed message key. With the {@code schema} property of the enriched
     * envelope the key is {@code {"payload": {<columns>}, "schema": {<the schema of a struct>}}}, and without
     * it the key is the object of the columns. A key column can itself have the name {@code payload}, so only
     * a key of the first form is unwrapped.
     */
    static JsonNode columnsOfMessageKey(JsonNode key) {
        if (key == null || !key.isObject()) {
            return key;
        }
        final JsonNode payload = key.get("payload");
        final JsonNode keySchema = key.get("schema");
        final boolean withSchema = payload != null && payload.isObject() && keySchema != null && keySchema.isObject()
                && "struct".equals(keySchema.path("type").asText());
        return withSchema ? payload : key;
    }

    /**
     * Resolves the payload node, handling both direct and nested {@code payload} structures.
     */
    private static JsonNode resolvePayload(JsonNode jsonNode) {
        JsonNode payloadNode = jsonNode.path("payload");
        return payloadNode.isMissingNode() ? jsonNode : payloadNode;
    }

    /**
     * Extracts the Debezium {@link Envelope.Operation} from the changefeed payload.
     *
     * @see #operationFor(JsonNode, BigDecimal, boolean)
     */
    Envelope.Operation extractOperation(TableId table, JsonNode payloadNode) {
        return operationFor(payloadNode, scanTimestamp(table), initialScanInProgress || tablesInScan.contains(table));
    }

    /** Returns the cursor of the changefeed that covers the table, or {@code null} if it is not known. */
    BigDecimal scanTimestamp(TableId table) {
        return scanTimestamps.get(table);
    }

    /**
     * Returns the Debezium {@link Envelope.Operation} of a changefeed event: READ for a row of the
     * initial scan (see {@link #isScanRow}), and otherwise what the {@code op} field says, falling back
     * to before/after presence detection.
     */
    static Envelope.Operation operationFor(JsonNode payloadNode, BigDecimal scanTimestamp, boolean initialScanInProgress) {
        if (isScanRow(payloadNode, scanTimestamp, initialScanInProgress)) {
            return Envelope.Operation.READ;
        }
        if (payloadNode.has("op")) {
            String op = payloadNode.get("op").asText();
            switch (op) {
                case "c":
                    return Envelope.Operation.CREATE;
                case "u":
                    return Envelope.Operation.UPDATE;
                case "d":
                    return Envelope.Operation.DELETE;
                case "r":
                    return Envelope.Operation.READ;
                default:
                    LOGGER.warn("Unknown operation type: {}", op);
            }
        }

        boolean hasBefore = payloadNode.has("before") && !payloadNode.get("before").isNull();
        boolean hasAfter = payloadNode.has("after") && !payloadNode.get("after").isNull();

        if (hasBefore && hasAfter) {
            return Envelope.Operation.UPDATE;
        }
        else if (hasAfter) {
            return Envelope.Operation.CREATE;
        }
        else if (hasBefore) {
            return Envelope.Operation.DELETE;
        }

        LOGGER.warn("Cannot determine operation type from payload structure");
        return Envelope.Operation.READ;
    }

    private static boolean isUpdateOrDelete(JsonNode payloadNode) {
        final String op = payloadNode.path("op").asText("");
        return "u".equals(op) || "d".equals(op);
    }

    /**
     * Returns {@code true} if a changefeed event is a row of the initial scan.
     * <p>CockroachDB reports the rows of the scan and the rows inserted afterwards in the same way, as
     * creates, and it can deliver an inserted row before the first resolved timestamp, which is what
     * ends the scan phase. With the {@code updated} option the two differ in their timestamp: a row of
     * the scan carries the timestamp of the scan, which is the cursor of the changefeed, and a row
     * inserted afterwards carries a later one. The connector creates its changefeeds with both, so it
     * compares the two whenever they are known. For a reused changefeed without them, every create
     * counts as a row of the scan for as long as the scan phase lasts.
     * <p>An update or a delete is always a change made after the scan. Emitted as a READ, a delete would
     * have no row image to build the record key from (debezium/dbz#3142).
     */
    static boolean isScanRow(JsonNode payloadNode, BigDecimal scanTimestamp, boolean initialScanInProgress) {
        if (isUpdateOrDelete(payloadNode)) {
            return false;
        }
        final BigDecimal updated = scanTimestamp == null ? null
                : parseDecimalTimestamp(payloadNode.path("source").path("ts_hlc").asText(null));
        if (updated != null) {
            return updated.compareTo(scanTimestamp) == 0;
        }
        return initialScanInProgress;
    }

    /**
     * Builds a multi-table {@code CREATE CHANGEFEED FOR table1, table2, ...} SQL statement.
     * Uses {@code full_table_name} so CockroachDB creates topics in {@code db.schema.table}
     * format, and adds {@code topic_prefix} so the final Kafka topic name is
     * {@code prefix.db.schema.table} -- matching what {@link #buildTopicName(TableId)} produces.
     * When no explicit sink topic prefix is configured, falls back to {@code topic.prefix}.
     */
    String buildSinkChangefeedQuery(List<TableId> tables, String cursor, boolean hasPriorOffset) {
        StringBuilder query = new StringBuilder();
        query.append("CREATE CHANGEFEED FOR TABLE ");
        query.append(tables.stream()
                .map(CockroachDBStreamingChangeEventSource::quoteTableId)
                .collect(Collectors.joining(", ")));

        String sinkUri = config.getChangefeedSinkUri();
        if (sinkUri == null || sinkUri.isBlank()) {
            // Without the property the connector can read an existing changefeed, and it cannot create one.
            throw new DebeziumException("The connector has to create a changefeed for " + tables + ", and "
                    + CockroachDBConnectorConfig.CHANGEFEED_SINK_URI.name() + " is not set. Set it to the sink of the "
                    + "changefeed, for example kafka://<host>:<port>.");
        }
        sinkUri = injectSinkTlsParams(sinkUri);
        // Use the resolved topic prefix verbatim so the user controls the separator. With
        // full_table_name, CockroachDB names topics <prefix><database>.<schema>.<table>, which is
        // exactly what buildTopicName subscribes to.
        String separator = sinkUri.contains("?") ? "&" : "?";
        sinkUri = sinkUri + separator + "topic_prefix=" + sinkUriParameter(resolveTopicPrefix());
        sinkUriOfTheStatement = sinkUri;
        query.append(" INTO '").append(sanitizeLiteral(sinkUri)).append("'");

        // full_table_name is kafka-specific: it drives the per-table topic naming the consumer
        // subscribes to. The remaining options are shared with the sinkless changefeed.
        query.append(" WITH full_table_name, ").append(buildChangefeedWithOptions(cursor, hasPriorOffset));
        return query.toString();
    }

    /**
     * Builds the {@code CREATE CHANGEFEED} statement for a sinkless changefeed: no {@code INTO},
     * no {@code topic_prefix}, no {@code full_table_name}, and no sink TLS injection. CockroachDB
     * streams the change events back over the SQL connection (see {@link #consumeSinkless}).
     */
    String buildSinklessChangefeedQuery(List<TableId> tables, String cursor, boolean hasPriorOffset) {
        StringBuilder query = new StringBuilder();
        query.append("CREATE CHANGEFEED FOR TABLE ");
        query.append(tables.stream()
                .map(CockroachDBStreamingChangeEventSource::quoteTableId)
                .collect(Collectors.joining(", ")));
        query.append(" WITH ").append(buildChangefeedWithOptions(cursor, hasPriorOffset));
        return query.toString();
    }

    /**
     * Builds the comma-separated {@code WITH} options shared by the sink-based and sinkless
     * changefeeds: the fixed enriched envelope, enriched_properties, updated/diff, the resolved
     * interval, the snapshot-derived initial_scan, the cursor to resume or to scan at, and any user
     * sink options. Returned without a leading comma so callers can prefix it with their own options
     * (for example {@code full_table_name} for the kafka sink).
     */
    private String buildChangefeedWithOptions(String cursor, boolean hasPriorOffset) {
        List<String> options = new ArrayList<>();
        // The user's own options are SQL in their own right and are passed through as they are. Escaping
        // their quotes would break every quoted value, for example min_checkpoint_frequency = '10s'.
        // They come first: when an option is given twice, CockroachDB uses the last value, so an option
        // that the connector sets itself keeps the connector's value.
        if (changefeedSinkOptions != null && !changefeedSinkOptions.trim().isEmpty()) {
            options.add(changefeedSinkOptions.trim());
        }
        // After the deprecated list, so that a property wins over it.
        options.addAll(changefeedOptionProperties);
        // The connector parses only the enriched envelope (it relies on the 'op' and 'ts_ns' fields
        // it provides), so the envelope is fixed rather than configurable.
        options.add("envelope = 'enriched'");

        String enrichedProperties = config.getChangefeedEnrichedProperties();
        if (enrichedProperties != null && !enrichedProperties.trim().isEmpty()) {
            options.add("enriched_properties = '" + sanitizeLiteral(enrichedProperties) + "'");
        }
        // snapshot.mode=initial_only ends with the scan, so its changefeeds must end there as well.
        final String initialScan = scansRegardlessOfSnapshotMode ? (isInitialOnly() ? "only" : "yes")
                : config.getInitialScanForSnapshotMode(hasPriorOffset);
        final boolean timestampCursor = isTimestampCursor(cursor);
        // Every changefeed gets updated, whatever cockroachdb.changefeed.include.updated says. The
        // connector reads the updated timestamp of each event for its own use: it compares it with
        // the cursor to recognize the rows of an initial scan (see isScanRow), and it identifies an
        // event by it to drop events that CockroachDB delivers more than once (see createEventId).
        if (!isInitialOnly()) {
            options.add("updated");
        }
        else if (config.isChangefeedIncludeUpdated()) {
            LOGGER.warn("Ignoring cockroachdb.changefeed.include.updated because snapshot.mode=initial_only maps to "
                    + "initial_scan='only', which CockroachDB does not allow together with updated.");
        }
        if (isDiffRequested()) {
            options.add("diff");
        }
        else if (config.isChangefeedIncludeDiff()) {
            LOGGER.warn("Ignoring cockroachdb.changefeed.include.diff because snapshot.mode=initial_only maps to "
                    + "initial_scan='only', which CockroachDB does not allow together with diff.");
        }
        if (isMvccTimestampRequested()) {
            options.add("mvcc_timestamp");
        }
        else if (config.isChangefeedIncludeMvccTimestamp()) {
            LOGGER.warn("Ignoring cockroachdb.changefeed.include.mvcc.timestamp because snapshot.mode=initial_only maps to "
                    + "initial_scan='only', which CockroachDB does not allow together with mvcc_timestamp. "
                    + "Events will not carry a per-row source.ts_hlc.");
        }
        // CockroachDB also rejects resolved together with initial_scan='only'. An initial_only run
        // detects the end of the scan without resolved timestamps (see completeInitialOnlySnapshot).
        if (!isInitialOnly()) {
            options.add("resolved = '" + sanitizeLiteral(config.getChangefeedResolvedInterval()) + "'");
        }

        if (initialScan != null) {
            options.add("initial_scan = '" + sanitizeLiteral(initialScan) + "'");
        }
        if (timestampCursor) {
            options.add("cursor = '" + sanitizeLiteral(cursor) + "'");
        }
        // kafka_sink_config takes a JSON document as a quoted SQL literal; the value is
        // validated as JSON at configuration time and internal single quotes are doubled here.
        String kafkaSinkConfig = config.getChangefeedKafkaSinkConfig();
        if (kafkaSinkConfig != null && !kafkaSinkConfig.trim().isEmpty()) {
            options.add("kafka_sink_config='" + sanitizeLiteral(kafkaSinkConfig) + "'");
        }
        return String.join(", ", options);
    }

    /**
     * The options of the {@code cockroachdb.changefeed.option.<name>} properties as they go into the
     * {@code WITH} clause: {@code <name> = '<value>'}, or the name alone for a property without a value.
     * The name goes into the statement as it is, so it has to be a plain option name. An option that is
     * reserved for the connector is refused: for an option that the connector writes, CockroachDB would use
     * the connector's value anyway, and the others would change what the connector reads.
     */
    private static List<String> changefeedOptionProperties(Map<String, String> properties) {
        final List<String> options = new ArrayList<>();
        for (Map.Entry<String, String> option : properties.entrySet()) {
            final String name = option.getKey();
            final String refusal = refusalOfChangefeedOption(name);
            if (refusal != null) {
                throw new DebeziumException(refusal);
            }
            final String value = option.getValue().trim();
            options.add(value.isEmpty() ? name : name + " = '" + sanitizeLiteral(value) + "'");
        }
        return options;
    }

    /**
     * Why the connector refuses the {@code cockroachdb.changefeed.option.<name>} property for an option, or
     * {@code null} for an option that it passes on. The task refuses such a property when it starts, and the
     * validation of the configuration reports it.
     *
     * @param name the part of the property name that follows the prefix
     */
    static String refusalOfChangefeedOption(String name) {
        final String property = CockroachDBConnectorConfig.CHANGEFEED_OPTION_PREFIX + name;
        if (!name.matches(CHANGEFEED_OPTION_NAME)) {
            return "The property " + property + " does not name a changefeed option. "
                    + "The name of an option consists of letters, digits and underscores.";
        }
        if (SPLIT_COLUMN_FAMILIES.equalsIgnoreCase(name)) {
            return "The property " + property + " sets a changefeed option that the connector "
                    + "does not support. " + NO_CHANGEFEED_PER_COLUMN_FAMILY;
        }
        final String ownProperty = OPTIONS_RESERVED_FOR_THE_CONNECTOR.get(name.toLowerCase(Locale.ROOT));
        if (ownProperty != null) {
            return "The property " + property + " sets a changefeed option that is reserved "
                    + "for the connector. " + ownProperty;
        }
        return null;
    }

    /**
     * The list of {@code cockroachdb.changefeed.sink.options} as it goes into the statement: as it is written,
     * without {@code split_column_families}. For a table with one column family the option changes nothing.
     * A table with more than one is then rejected by CockroachDB, instead of being read with one event per
     * column family.
     */
    private static String sinkOptionsOfTheChangefeed(String sinkOptions) {
        if (sinkOptions == null) {
            return null;
        }
        final String usable = withoutSplitColumnFamilies(sinkOptions);
        if (!usable.equals(sinkOptions)) {
            LOGGER.warn("The property {} sets the changefeed option {}, which the connector leaves out of the changefeed. {}",
                    CockroachDBConnectorConfig.CHANGEFEED_SINK_OPTIONS.name(), SPLIT_COLUMN_FAMILIES, NO_CHANGEFEED_PER_COLUMN_FAMILY);
        }
        return usable;
    }

    /**
     * Returns a list of changefeed options, as a user writes it in SQL, without the option
     * {@code split_column_families}. The rest of the list keeps its text, and a list without the option is
     * returned as it is. A comma in a quoted value or in a quoted identifier separates nothing. A quoted value
     * ends at its quote, a doubled quote is a quote in the value, and a value with the prefix {@code e} or
     * {@code E} takes a backslash as an escape. The option is found by a plain or a quoted name.
     */
    static String withoutSplitColumnFamilies(String sinkOptions) {
        final List<String> kept = new ArrayList<>();
        boolean found = false;
        for (String option : sinkOptionTokens(sinkOptions)) {
            if (SPLIT_COLUMN_FAMILIES.equals(sinkOptionName(option))) {
                found = true;
            }
            else {
                kept.add(option);
            }
        }
        return found ? String.join(",", kept) : sinkOptions;
    }

    /**
     * Splits a list of changefeed options, as a user writes it in SQL, into its options. Every option keeps
     * its text. The rules for commas, quotes and escapes are the ones of {@link #withoutSplitColumnFamilies}.
     */
    private static List<String> sinkOptionTokens(String sinkOptions) {
        final List<String> tokens = new ArrayList<>();
        boolean quoted = false;
        boolean escapes = false;
        boolean quotedIdentifier = false;
        int start = 0;
        for (int i = 0; i <= sinkOptions.length(); i++) {
            final char current = i < sinkOptions.length() ? sinkOptions.charAt(i) : ',';
            if (quoted && i < sinkOptions.length()) {
                if (current == '\\' && escapes && i + 1 < sinkOptions.length()) {
                    i++;
                }
                else if (current == '\'') {
                    if (i + 1 < sinkOptions.length() && sinkOptions.charAt(i + 1) == '\'') {
                        i++;
                    }
                    else {
                        quoted = false;
                    }
                }
            }
            else if (quotedIdentifier && i < sinkOptions.length()) {
                quotedIdentifier = current != '"';
            }
            else if (current == '\'' && i < sinkOptions.length()) {
                quoted = true;
                escapes = i > 0 && "eE".indexOf(sinkOptions.charAt(i - 1)) >= 0;
            }
            else if (current == '"' && i < sinkOptions.length()) {
                quotedIdentifier = true;
            }
            else if (current == ',') {
                tokens.add(sinkOptions.substring(start, Math.min(i, sinkOptions.length())));
                start = i + 1;
            }
        }
        return tokens;
    }

    /** The name of one option of the list in lower case, without its value and without the quotes of a quoted name. */
    private static String sinkOptionName(String option) {
        final String name = option.split("=", 2)[0].trim();
        final boolean quotedName = name.length() > 1
                && (name.startsWith("\"") && name.endsWith("\"") || name.startsWith("'") && name.endsWith("'"));
        return (quotedName ? name.substring(1, name.length() - 1) : name).toLowerCase(Locale.ROOT);
    }

    /**
     * Resolves the intermediate-topic prefix. When the user sets
     * {@code cockroachdb.changefeed.sink.topic.prefix}, it is used verbatim so the user controls the
     * separator (for example {@code crdb.} or {@code env-prod-}). When it is not set, it defaults to
     * {@code <topic.prefix>.} so the default topic layout remains
     * {@code <topic.prefix>.<database>.<schema>.<table>}.
     */
    private String resolveTopicPrefix() {
        String topicPrefix = config.getChangefeedSinkTopicPrefix();
        if (topicPrefix != null && !topicPrefix.trim().isEmpty()) {
            return topicPrefix;
        }
        return config.getLogicalName() + ".";
    }

    /**
     * Builds the topic name for a table: {@code <prefix><database>.<schema>.<table>}, where the
     * prefix already carries its own separator (see {@link #resolveTopicPrefix()}), and where a character
     * that Kafka does not accept in a topic name is escaped (see {@link ChangefeedTopicName}). This must match
     * the topic that CockroachDB produces for {@code topic_prefix=<prefix>} with {@code full_table_name}.
     */
    String buildTopicName(TableId table) {
        return ChangefeedTopicName.of(resolveTopicPrefix() + config.getDatabaseName() + "." + table.schema() + "." + table.table());
    }

    /**
     * Returns the table of every intermediate topic.
     *
     * <p>Two tables can have the same topic, because CockroachDB cuts a topic name of more than
     * {@value ChangefeedTopicName#MAX_LENGTH} characters. CockroachDB then writes the events of both tables to
     * the one topic, and the connector could not tell which of the two tables an event belongs to.</p>
     */
    Map<String, TableId> topicsOf(List<TableId> tables) {
        final Map<String, TableId> topics = new HashMap<>();
        for (TableId table : tables) {
            final String topicName = buildTopicName(table);
            final TableId other = topics.put(topicName, table);
            if (other != null && !other.equals(table) && !config.isSinklessChangefeed()) {
                throw new DebeziumException("The tables " + quoteTableId(other) + " and " + quoteTableId(table)
                        + " have the same changefeed topic '" + topicName + "', so the connector could not tell their "
                        + "events apart. CockroachDB names the topic of a table <topic prefix><database>.<schema>.<table> "
                        + "and cuts a name of more than " + ChangefeedTopicName.MAX_LENGTH + " characters. Capture the two "
                        + "tables with separate connectors, or with " + CockroachDBConnectorConfig.CHANGEFEED_SINK_TYPE.name()
                        + "=sinkless.");
            }
            LOGGER.debug("Mapped topic {} -> table {}", topicName, table);
        }
        return topics;
    }

    /**
     * A text as the value of a parameter of the sink URI. CockroachDB reads the URI as a URL: a plus sign in a
     * parameter is a space, a percent sign begins an escape, and an ampersand ends the parameter. A text of
     * letters, digits, dots, hyphens and underscores stays as it is.
     */
    private static String sinkUriParameter(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    /**
     * Sanitizes a SQL string literal value by escaping single quotes.
     * Prevents SQL injection in changefeed query parameters.
     */
    private static String sanitizeLiteral(String value) {
        if (value == null) {
            return "";
        }
        return value.replace("'", "''");
    }

    /**
     * Quotes each structured table identifier component independently. Using the {@link TableId}
     * parts avoids ambiguity when a legal component itself contains a dot, and doubling embedded
     * quotes follows the PostgreSQL/CockroachDB identifier escaping rules.
     */
    static String quoteTableId(TableId tableId) {
        List<String> components = tableIdComponents(tableId);
        return components.stream()
                .map(CockroachDBStreamingChangeEventSource::quoteIdentifier)
                .collect(Collectors.joining("."));
    }

    private static String quoteIdentifier(String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    /**
     * Extracts the table names a changefeed captures from its {@code SHOW CHANGEFEED JOBS}
     * description. The description echoes the creation statement in the form
     * {@code CREATE CHANGEFEED FOR TABLE a, TABLE b, ... INTO '...' WITH OPTIONS (...)}
     * (format captured from a live v25.4 cluster). SQL quotes are parsed rather than blindly
     * stripped so dots, commas, and escaped quotes inside a component remain intact.
     */
    static List<String> parseChangefeedTables(String description) {
        return parseChangefeedTableComponents(description).stream()
                .map(parts -> String.join(".", parts))
                .collect(Collectors.toList());
    }

    private static List<List<String>> parseChangefeedTableComponents(String description) {
        if (description == null) {
            return List.of();
        }
        // The name of a table can have the word that ends the list of tables.
        int forIdx = description.indexOf(" FOR ");
        int intoIdx = forIdx < 0 ? -1 : indexOutsideQuotedNames(description, " INTO ", forIdx + 5);
        if (forIdx < 0 || intoIdx < 0) {
            return List.of();
        }
        String tableList = description.substring(forIdx + 5, intoIdx);
        List<List<String>> tables = new ArrayList<>();
        for (String token : splitOutsideQuotes(tableList, ',')) {
            String name = token.trim();
            if (name.regionMatches(true, 0, "TABLE ", 0, 6)) {
                name = name.substring(6).trim();
            }
            if (!name.isEmpty()) {
                tables.add(parseQualifiedIdentifier(name));
            }
        }
        return tables;
    }

    /**
     * The index of the first occurrence of a text that is no part of a quoted identifier, or -1. A quote
     * inside a quoted identifier is doubled, which ends and begins the identifier without a character between.
     */
    private static int indexOutsideQuotedNames(String value, String text, int from) {
        boolean quoted = false;
        for (int i = from; i < value.length(); i++) {
            if (value.charAt(i) == '"') {
                quoted = !quoted;
            }
            else if (!quoted && value.startsWith(text, i)) {
                return i;
            }
        }
        return -1;
    }

    private static List<String> splitOutsideQuotes(String value, char delimiter) {
        List<String> tokens = new ArrayList<>();
        StringBuilder token = new StringBuilder();
        boolean quoted = false;
        for (int i = 0; i < value.length(); i++) {
            char current = value.charAt(i);
            if (current == '"') {
                token.append(current);
                if (quoted && i + 1 < value.length() && value.charAt(i + 1) == '"') {
                    token.append(value.charAt(++i));
                }
                else {
                    quoted = !quoted;
                }
            }
            else if (current == delimiter && !quoted) {
                tokens.add(token.toString());
                token.setLength(0);
            }
            else {
                token.append(current);
            }
        }
        tokens.add(token.toString());
        return tokens;
    }

    private static List<String> parseQualifiedIdentifier(String identifier) {
        List<String> components = new ArrayList<>();
        for (String token : splitOutsideQuotes(identifier, '.')) {
            String component = token.trim();
            if (component.length() >= 2 && component.charAt(0) == '"'
                    && component.charAt(component.length() - 1) == '"') {
                component = component.substring(1, component.length() - 1).replace("\"\"", "\"");
            }
            components.add(component);
        }
        return components;
    }

    static boolean descriptionCapturesTable(String description, TableId table) {
        List<String> expected = tableIdComponents(table);
        return parseChangefeedTableComponents(description).stream()
                .anyMatch(captured -> qualifiedSuffixMatches(captured, expected));
    }

    static List<String> findExtraCapturedTables(String description, Collection<TableId> includedTables) {
        List<List<String>> included = includedTables.stream()
                .map(CockroachDBStreamingChangeEventSource::tableIdComponents)
                .collect(Collectors.toList());
        List<String> extras = new ArrayList<>();
        for (List<String> captured : parseChangefeedTableComponents(description)) {
            if (included.stream().noneMatch(candidate -> qualifiedSuffixMatches(captured, candidate))) {
                extras.add(String.join(".", captured));
            }
        }
        return extras;
    }

    private static List<String> tableIdComponents(TableId tableId) {
        List<String> components = new ArrayList<>(3);
        if (tableId.catalog() != null && !tableId.catalog().isEmpty()) {
            components.add(tableId.catalog());
        }
        if (tableId.schema() != null && !tableId.schema().isEmpty()) {
            components.add(tableId.schema());
        }
        if (tableId.table() != null && !tableId.table().isEmpty()) {
            components.add(tableId.table());
        }
        return components;
    }

    private static boolean qualifiedSuffixMatches(List<String> first, List<String> second) {
        int shared = Math.min(first.size(), second.size());
        for (int offset = 1; offset <= shared; offset++) {
            if (!first.get(first.size() - offset).equals(second.get(second.size() - offset))) {
                return false;
            }
        }
        return shared > 0;
    }

    /**
     * Reads any configured sink TLS files, base64-encodes their contents, and
     * appends them as query parameters on the sink URI in the form expected by
     * the configured sink type. File-based values overwrite any same-named
     * parameter that was already present inline in the URI.
     *
     * <p>Currently only the Kafka sink is supported, where the parameters are
     * {@code ca_cert}, {@code client_cert}, {@code client_key}, and
     * {@code tls_enabled=true}. Other sink types pass through unchanged.
     */
    private String injectSinkTlsParams(String sinkUri) {
        if (!config.isChangefeedSinkTlsEnabled()) {
            return sinkUri;
        }
        if (!"kafka".equalsIgnoreCase(config.getChangefeedSinkType())) {
            return sinkUri;
        }
        String result = stripQueryParams(sinkUri, "ca_cert", "client_cert", "client_key", "tls_enabled");
        result = appendParam(result, "ca_cert", encodeTlsFile(config.getChangefeedSinkTlsCaCertFile()));
        result = appendParam(result, "client_cert", encodeTlsFile(config.getChangefeedSinkTlsClientCertFile()));
        result = appendParam(result, "client_key", encodeTlsFile(config.getChangefeedSinkTlsClientKeyFile()));
        result = appendParam(result, "tls_enabled", "true");
        return result;
    }

    private static String encodeTlsFile(String filePath) {
        if (filePath == null || filePath.isEmpty()) {
            return null;
        }
        try {
            byte[] bytes = Files.readAllBytes(Path.of(filePath));
            String base64 = Base64.getEncoder().encodeToString(bytes);
            return URLEncoder.encode(base64, StandardCharsets.UTF_8);
        }
        catch (IOException e) {
            throw new IllegalStateException("Failed to read sink TLS file: " + filePath, e);
        }
    }

    /**
     * Prefix for properties passed verbatim to the connector's changefeed {@link KafkaConsumer}.
     * Anything under {@code cockroachdb.changefeed.kafka.consumer.override.<kafka-property>} is applied
     * directly to the consumer (for example {@code ...override.security.protocol=SSL}), following the
     * same passthrough convention Debezium uses for its schema-history and signal Kafka clients. This
     * is the escape hatch for SASL, custom trust/key stores, or overriding any auto-derived value.
     */
    /**
     * Kafka SSL store type for inline PEM material. Kafka exposes constants for the SSL config keys
     * (see {@link SslConfigs}) but not for this store-type value, so it is named here. It lets the
     * consumer reuse the connector's PEM sink TLS files directly without converting them to a JKS store.
     */
    private static final String PEM_STORE_TYPE = "PEM";

    /**
     * Configures security for the connector's changefeed consumer. The consumer is a normal Kafka
     * client and is separate from the changefeed push to CockroachDB's Kafka sink, so it needs its
     * own security settings to read from a secured broker.
     *
     * <p>Two layers, applied in order so the passthrough wins:
     * <ol>
     * <li>If {@code cockroachdb.changefeed.sink.tls.*} is set (the same PEM material used to push the
     * changefeed over mTLS), derive {@code security.protocol=SSL} plus a PEM truststore (from the CA)
     * and, when a client cert and key are present, a PEM keystore. This makes the mTLS round-trip work
     * with no extra configuration.</li>
     * <li>Apply every {@code cockroachdb.changefeed.kafka.consumer.override.*} property verbatim, which
     * overrides the derived values and covers SASL, JKS stores, or a differently-secured broker.</li>
     * </ol>
     */
    static void applyConsumerSecurity(CockroachDBConnectorConfig config, Properties props) {
        if (config.isChangefeedSinkTlsEnabled()) {
            props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, SecurityProtocol.SSL.name());
            String caCert = config.getChangefeedSinkTlsCaCertFile();
            if (caCert != null && !caCert.isEmpty()) {
                props.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, PEM_STORE_TYPE);
                props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, caCert);
            }
            String clientCert = config.getChangefeedSinkTlsClientCertFile();
            String clientKey = config.getChangefeedSinkTlsClientKeyFile();
            if (clientCert != null && !clientCert.isEmpty() && clientKey != null && !clientKey.isEmpty()) {
                props.put(SslConfigs.SSL_KEYSTORE_TYPE_CONFIG, PEM_STORE_TYPE);
                props.put(SslConfigs.SSL_KEYSTORE_CERTIFICATE_CHAIN_CONFIG, readFileContent(clientCert));
                props.put(SslConfigs.SSL_KEYSTORE_KEY_CONFIG, readFileContent(clientKey));
            }
            LOGGER.info("Derived SSL config for the changefeed consumer from cockroachdb.changefeed.sink.tls.* (security.protocol=SSL)");
        }

        Configuration overrides = config.getChangefeedKafkaConsumerOverrides();
        int applied = 0;
        for (String key : overrides.keys()) {
            props.put(key, overrides.getString(key));
            applied++;
        }
        if (applied > 0) {
            LOGGER.info("Applied {} '{}*' property/properties to the changefeed consumer", applied,
                    CockroachDBConnectorConfig.CHANGEFEED_KAFKA_CONSUMER_OVERRIDE_PREFIX);
        }
    }

    private static String readFileContent(String filePath) {
        try {
            return new String(Files.readAllBytes(Path.of(filePath)), StandardCharsets.UTF_8);
        }
        catch (IOException e) {
            throw new IllegalStateException("Failed to read sink TLS file for the changefeed consumer: " + filePath, e);
        }
    }

    private static String appendParam(String uri, String key, String value) {
        if (value == null) {
            return uri;
        }
        String separator = uri.contains("?") ? "&" : "?";
        return uri + separator + key + "=" + value;
    }

    private static String stripQueryParams(String uri, String... keys) {
        int queryStart = uri.indexOf('?');
        if (queryStart < 0) {
            return uri;
        }
        String base = uri.substring(0, queryStart);
        String query = uri.substring(queryStart + 1);
        Set<String> toRemove = Set.of(keys);
        String kept = Arrays.stream(query.split("&"))
                .filter(pair -> !pair.isEmpty())
                .filter(pair -> {
                    int eq = pair.indexOf('=');
                    String name = eq < 0 ? pair : pair.substring(0, eq);
                    return !toRemove.contains(name);
                })
                .collect(Collectors.joining("&"));
        return kept.isEmpty() ? base : base + "?" + kept;
    }

    /**
     * Parses a CockroachDB resolved timestamp string into an {@link Instant}.
     *
     * <p>CockroachDB uses HLC (Hybrid Logical Clock) timestamps in the format
     * {@code <wall_time_nanos>.<logical_counter>}, e.g. {@code "1772695406971781718.0000000000"}.
     * The integer part is wall-clock time in <b>nanoseconds</b> since Unix epoch;
     * the fractional part is a logical counter (not sub-nanoseconds).</p>
     */
    static Instant parseResolvedTimestamp(String resolvedTs) {
        if (resolvedTs == null || resolvedTs.isEmpty()) {
            return Instant.EPOCH;
        }
        try {
            String[] parts = resolvedTs.split("\\.");
            long wallTimeNanos = Long.parseLong(parts[0]);
            long seconds = wallTimeNanos / 1_000_000_000L;
            long nanos = wallTimeNanos % 1_000_000_000L;
            return Instant.ofEpochSecond(seconds, nanos);
        }
        catch (NumberFormatException | ArithmeticException e) {
            LOGGER.warn("Unable to parse resolved timestamp '{}', using epoch", resolvedTs);
            return Instant.EPOCH;
        }
    }

    /**
     * Detects whether the incoming event's fields differ from the registered table schema.
     * Compares JSON field names in the event data against the table's column names.
     * Returns {@code true} if a new field is present or a registered column is absent.
     */
    static boolean hasSchemaChanged(JsonNode dataNode, Table table) {
        return hasSchemaChanged(dataNode, table, Set.of(), Set.of());
    }

    /**
     * Detects whether the incoming event's fields differ from the registered table schema, for a table whose
     * events have fields that are no columns of the registered table.
     *
     * @param virtualColumns the names of the virtual computed columns of the table. A changefeed leaves such a
     *            column out of an event, or carries it as {@code null} with the changefeed option
     *            {@code virtual_columns = 'null'}, whether or not the registered table has the column. Neither
     *            says that the table has changed, and reading the table definition again would not change the
     *            answer for the next event. A value in such a field does say it: a changefeed sends none for
     *            a virtual column, so the column is a stored one by now.
     * @param fieldsWithoutColumn the names of the fields that the events of the table carry as {@code null}
     *            and that the table definition does not have (see {@link #nullFieldsWithoutColumn})
     */
    static boolean hasSchemaChanged(JsonNode dataNode, Table table, Set<String> virtualColumns, Set<String> fieldsWithoutColumn) {
        final Difference difference = differenceFrom(dataNode, table, virtualColumns, fieldsWithoutColumn);
        if (difference != null) {
            LOGGER.info("Schema change detected for table {}: {}", table.id(), difference);
        }
        return difference != null;
    }

    /**
     * How an event differs from the definition of its table.
     *
     * @param fields the fields of the event that the table has no column for
     * @param columns the columns of the table that are not nullable and that the event has no field for
     */
    record Difference(Set<String> fields, Set<String> columns) {

        @Override
        public String toString() {
            return fields.isEmpty()
                    ? "registered non-nullable column '" + columns.iterator().next() + "' absent from event"
                    : "new field '" + fields.iterator().next() + "' in event";
        }
    }

    /**
     * Compares the fields of a row image with the columns of the registered table.
     *
     * @param virtualColumns see {@link #hasSchemaChanged(JsonNode, Table, Set, Set)}
     * @param fieldsWithoutColumn see {@link #hasSchemaChanged(JsonNode, Table, Set, Set)}
     * @return the difference, or {@code null} when the event fits the table
     */
    static Difference differenceFrom(JsonNode dataNode, Table table, Set<String> virtualColumns, Set<String> fieldsWithoutColumn) {
        // New columns: an event field that the registered table has no column for
        Set<String> fields = null;
        final Iterator<String> fieldNames = dataNode.fieldNames();
        while (fieldNames.hasNext()) {
            final String field = fieldNames.next();
            if (table.columnWithName(field) != null) {
                continue;
            }
            final boolean withoutColumn = virtualColumns.contains(field) || fieldsWithoutColumn.contains(field);
            if (!withoutColumn || !dataNode.get(field).isNull()) {
                if (fields == null) {
                    fields = new LinkedHashSet<>();
                }
                fields.add(field);
            }
        }

        // Dropped non-nullable columns: a registered column that the event does not have
        Set<String> columns = null;
        for (Column col : table.columns()) {
            if (!col.isOptional() && !dataNode.has(col.name()) && !virtualColumns.contains(col.name())) {
                if (columns == null) {
                    columns = new LinkedHashSet<>();
                }
                columns.add(col.name());
            }
        }
        if (fields == null && columns == null) {
            return null;
        }
        return new Difference(fields == null ? Set.of() : fields, columns == null ? Set.of() : columns);
    }

    /**
     * Whether an event was written before the connector read the definition of its table, so that the
     * definition is no older than the event.
     * <p>The time of an event is the timestamp of the {@code updated} option, which every changefeed that the
     * connector creates has: CockroachDB writes an event with the columns that the table has at that
     * timestamp, also the rows that a column backfill emits. The MVCC timestamp is no such time, because a row
     * that a backfill emits has the timestamp of its last change and the columns of the new table.
     * <p>An event of a changefeed without the option has only the time at which the changefeed processed it,
     * which is later than the change. It is the clock of another node than the one that answered the read, so
     * such an event counts as older when it was processed {@link #PROCESSING_TIME_MARGIN_NANOS} before the read.
     *
     * @param payloadNode the payload of the event
     * @param definitionReadAt the cluster timestamp from before the definition was read, or {@code null} when
     *            it is not known
     */
    static boolean isOlderThanDefinition(JsonNode payloadNode, BigDecimal definitionReadAt) {
        if (definitionReadAt == null) {
            return false;
        }
        final JsonNode updated = payloadNode.path("source").path("ts_hlc");
        if (!updated.isMissingNode() && !updated.isNull()) {
            final BigDecimal timestamp = parseDecimalTimestamp(updated.asText());
            return timestamp != null && timestamp.compareTo(definitionReadAt) <= 0;
        }
        final JsonNode processed = payloadNode.path("ts_ns");
        if (!processed.isIntegralNumber() || !processed.canConvertToLong() || processed.longValue() < EARLIEST_PROCESSING_TIME_NANOS) {
            return false;
        }
        return BigDecimal.valueOf(processed.longValue()).add(BigDecimal.valueOf(PROCESSING_TIME_MARGIN_NANOS)).compareTo(definitionReadAt) <= 0;
    }

    /**
     * Returns the table definition to emit an event with: the one that the connector has, or the one that it
     * reads because the event differs from it.
     * <p>A read is several catalog queries, and no read explains an event that is older than the definition
     * (see {@link #isOlderThanDefinition}): after a column was dropped, renamed, or added as {@code NOT NULL},
     * the events from before that have the old fields. The connector emits such an event with the definition
     * that it has, as it would with the one that it would read (debezium/dbz#3256).
     * <p>That holds for {@link #DEFINITION_READ_INTERVAL_NANOS} after a read. Then the connector reads the
     * definition again for such an event: a {@code DROP COLUMN} that fails or is cancelled gives the column
     * back, and nothing in the older events says so.
     * <p>An event that is not older than the definition is one that a read can explain, also when the last
     * read did not: the node that answers a read can be behind the node that wrote the event, and then the
     * read misses a column that was just added. The one field that no read explains in a newer event is the
     * column of a {@code DROP COLUMN} that has not finished, which CockroachDB no longer lists and sends as
     * {@code null} until the backfill of the statement has ended (see {@link #nullFieldsWithoutColumn}).
     *
     * @param read when the connector read {@code definition}, asked for before the definition
     * @param dataNode the row image of the event
     */
    private Table definitionFor(TableId table, Table definition, CockroachDBSchema.DefinitionRead read, JsonNode payloadNode, JsonNode dataNode) {
        final Difference difference = differenceFrom(dataNode, definition, schema.virtualColumnsOf(table), fieldsWithoutColumn.getOrDefault(table, Set.of()));
        if (difference == null) {
            return definition;
        }
        if (read != null && nanoTime() - read.nanoTime() < DEFINITION_READ_INTERVAL_NANOS && isOlderThanDefinition(payloadNode, read.clusterTime())) {
            if (reportedDifferencesOfOlderEvents.add(table + ": " + difference)) {
                LOGGER.info("An event of table {} that is older than the table definition differs from it: {}. Reading the "
                        + "definition again does not explain such an event, so the connector reads it for them at most every {} "
                        + "seconds. It emits the event with the definition that it has, without the fields that the table has no "
                        + "column for.", table, difference, TimeUnit.NANOSECONDS.toSeconds(DEFINITION_READ_INTERVAL_NANOS));
            }
            return definition;
        }
        LOGGER.info("Schema change detected for table {}: {}", table, difference);
        final Table refreshed = refreshTableSchema(table);
        rememberFieldsWithoutColumn(table, refreshed, dataNode);
        return refreshed;
    }

    /** The time for {@link #DEFINITION_READ_INTERVAL_NANOS}. A test sets it. */
    long nanoTime() {
        return System.nanoTime();
    }

    /**
     * Tells the incremental snapshot that the connector has read another definition of a table. A snapshot of
     * that table holds the rows of a chunk until the window of the chunk closes, with their values in the
     * places of the columns that the table had when the chunk was read, and it emits them with the definition
     * that the table has then. So it reads the chunk again (see
     * {@link CockroachDBSignalBasedIncrementalSnapshotChangeEventSource#processSchemaChange}). This happens
     * before the event that showed the change is emitted, as for a connector that gets a schema change as an
     * event of its own.
     */
    private void definitionChanged(TableId table, CockroachDBOffsetContext offsetContext) throws InterruptedException {
        final IncrementalSnapshotChangeEventSource<CockroachDBPartition, TableId> snapshot = dispatcher.getIncrementalSnapshotChangeEventSource();
        if (snapshot != null) {
            snapshot.processSchemaChange(currentPartition, offsetContext, table);
        }
    }

    /**
     * Tells the incremental snapshot that the connector has started a changefeed that does not start at a
     * cursor of the offsets: one without a cursor, or the one that takes the place of a changefeed that failed
     * at its cursor, whose scan starts at the current time. Such a changefeed does not deliver the signals of
     * a chunk that the snapshot has read before, so the snapshot reads that chunk again at the next resolved
     * timestamp (see
     * {@link CockroachDBSignalBasedIncrementalSnapshotChangeEventSource#changefeedStartedWithoutCursor}).
     */
    private void changefeedStartedWithoutCursor() {
        final CockroachDBSignalBasedIncrementalSnapshotChangeEventSource snapshot = incrementalSnapshot();
        if (snapshot != null) {
            snapshot.changefeedStartedWithoutCursor();
        }
    }

    /** The incremental snapshot of the connector, or {@code null} for a connector that has none. */
    private CockroachDBSignalBasedIncrementalSnapshotChangeEventSource incrementalSnapshot() {
        final IncrementalSnapshotChangeEventSource<CockroachDBPartition, TableId> snapshot = dispatcher != null
                ? dispatcher.getIncrementalSnapshotChangeEventSource()
                : null;
        return snapshot instanceof CockroachDBSignalBasedIncrementalSnapshotChangeEventSource
                ? (CockroachDBSignalBasedIncrementalSnapshotChangeEventSource) snapshot
                : null;
    }

    /**
     * Returns the fields of a row image that are {@code null} and that the table has no column for. The
     * connector calls this with the table definition that it has just read because of the event. Such a field
     * is one that CockroachDB sends for a column that no catalog view lists, for example the column of an
     * expression index with the changefeed option {@code virtual_columns = 'null'}. Reading the definition
     * again for the next event would give the same answer.
     */
    static Set<String> nullFieldsWithoutColumn(JsonNode dataNode, Table table) {
        final Set<String> fields = new LinkedHashSet<>();
        final Iterator<Map.Entry<String, JsonNode>> entries = dataNode.fields();
        while (entries.hasNext()) {
            final Map.Entry<String, JsonNode> field = entries.next();
            if (field.getValue().isNull() && table.columnWithName(field.getKey()) == null) {
                fields.add(field.getKey());
            }
        }
        return fields;
    }

    /**
     * Remembers, after the table definition was read because of an event, the fields of the event that the
     * definition does not explain (see {@link #nullFieldsWithoutColumn}).
     */
    private void rememberFieldsWithoutColumn(TableId tableId, Table table, JsonNode dataNode) {
        if (table == null) {
            return;
        }
        final Set<String> fields = nullFieldsWithoutColumn(dataNode, table);
        fields.removeAll(schema.virtualColumnsOf(tableId));
        for (String field : fields) {
            if (fieldsWithoutColumn.computeIfAbsent(tableId, id -> ConcurrentHashMap.newKeySet()).add(field)) {
                LOGGER.info("The events of table {} carry the field '{}' as null, and the table definition has no column of "
                        + "that name. The connector leaves the field out, and it reads the table definition again when the "
                        + "field has a value.", tableId, field);
            }
        }
    }

    /**
     * Refreshes the schema for a table by re-querying {@code information_schema}
     * through the persistent connection kept alive during streaming.
     */
    Table refreshTableSchema(TableId tableId) {
        try {
            return doRefreshTableSchema(tableId);
        }
        catch (Exception first) {
            LOGGER.warn("Schema refresh for table {} failed ({}); reconnecting and retrying",
                    tableId, first.getMessage());
            try {
                reconnectSchemaRefreshConnection();
                return doRefreshTableSchema(tableId);
            }
            catch (Exception second) {
                // Never skip the event: fail the task so the error handler classifies the
                // SQLException in the cause chain as retriable and the restart replays the
                // event from the stored consumer position (debezium/dbz#2322).
                throw new DebeziumException("Schema refresh for table " + tableId
                        + " failed after reconnecting; failing the task so the event is replayed "
                        + "instead of skipped", second);
            }
        }
    }

    Table doRefreshTableSchema(TableId tableId) throws Exception {
        if (schemaRefreshConnection == null) {
            throw new IllegalStateException("No connection available for schema refresh");
        }
        return schema.refreshTable(schemaRefreshConnection, tableId);
    }

    /**
     * Replaces the long-lived schema refresh connection. Load balancers and proxies close
     * idle connections underneath the connector, and a schema refresh may be the first use
     * in minutes, so a failed refresh reconnects before retrying.
     */
    void reconnectSchemaRefreshConnection() throws SQLException {
        CockroachDBConnection old = schemaRefreshConnection;
        if (old != null) {
            try {
                old.close();
            }
            catch (Exception e) {
                LOGGER.debug("Closing the stale schema refresh connection failed: {}", e.getMessage());
            }
        }
        CockroachDBConnection fresh = new CockroachDBConnection(config);
        fresh.connect();
        schemaRefreshConnection = fresh;
        LOGGER.info("Reconnected the schema refresh connection");
    }

    @Override
    public CockroachDBOffsetContext getOffsetContext() {
        return currentOffsetContext;
    }

    @Override
    public Optional<OffsetActivityMonitor<CockroachDBPartition, CockroachDBOffsetContext>> getOffsetActivityMonitor() {
        if (offsetActivityMonitor == null) {
            offsetActivityMonitor = new CockroachDBOffsetActivityMonitor(config.getOffsetActivityMonitorInterval());
        }
        return Optional.of(offsetActivityMonitor);
    }

    public void stop() {
        running.set(false);
        LOGGER.info("Stopping CockroachDB streaming change event source");
    }
}
