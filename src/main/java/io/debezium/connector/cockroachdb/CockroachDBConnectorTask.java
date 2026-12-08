/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.bean.StandardBeanNames;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.config.Field;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.base.QueueProviderService;
import io.debezium.connector.cockroachdb.connection.CockroachDBConnection;
import io.debezium.connector.common.BaseSourceTask;
import io.debezium.connector.common.CdcSourceTaskContext;
import io.debezium.connector.common.DebeziumHeaderProducer;
import io.debezium.document.DocumentReader;
import io.debezium.jdbc.DefaultMainConnectionProvidingConnectionFactory;
import io.debezium.jdbc.MainConnectionProvidingConnectionFactory;
import io.debezium.pipeline.ChangeEventSourceCoordinator;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.metrics.DefaultChangeEventSourceMetricsFactory;
import io.debezium.pipeline.notification.NotificationService;
import io.debezium.pipeline.signal.SignalProcessor;
import io.debezium.pipeline.spi.Offsets;
import io.debezium.relational.TableId;
import io.debezium.schema.SchemaFactory;
import io.debezium.schema.SchemaNameAdjuster;
import io.debezium.spi.topic.TopicNamingStrategy;
import io.debezium.util.Clock;
import io.debezium.util.LoggingContext;

/**
 * Kafka Connect SourceTask for CockroachDB.
 *
 * <p>Extends Debezium's {@link BaseSourceTask} to integrate with the standard
 * coordinator/queue/dispatcher pipeline. Consumes CockroachDB sink changefeeds
 * (via Kafka) and produces Debezium-formatted change events.</p>
 *
 * @author Virag Tripathi
 */
public class CockroachDBConnectorTask extends BaseSourceTask<CockroachDBPartition, CockroachDBOffsetContext> {

    private static final Logger LOGGER = LoggerFactory.getLogger(CockroachDBConnectorTask.class);
    private static final String CONTEXT_NAME = "cockroachdb-connector-task";

    private volatile CockroachDBTaskContext taskContext;
    private volatile CockroachDBSchema schema;
    private volatile CockroachDBErrorHandler errorHandler;
    private volatile ChangeEventQueue<DataChangeEvent> queue;
    private volatile CockroachDBConnection beanRegistryJdbcConnection;

    @Override
    public String version() {
        return Module.version();
    }

    @Override
    public CdcSourceTaskContext<? extends CommonConnectorConfig> preStart(Configuration config) {
        final CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);
        taskContext = new CockroachDBTaskContext(config, connectorConfig);
        return taskContext;
    }

    @Override
    protected ChangeEventSourceCoordinator<CockroachDBPartition, CockroachDBOffsetContext> start(Configuration config) {
        final CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);
        final TopicNamingStrategy<TableId> topicNamingStrategy = connectorConfig.getTopicNamingStrategy(
                CommonConnectorConfig.TOPIC_NAMING_STRATEGY);
        final SchemaNameAdjuster schemaNameAdjuster = connectorConfig.schemaNameAdjuster();
        final Clock clock = Clock.system();

        // Service providers
        registerServiceProviders(connectorConfig.getServiceRegistry());

        CockroachDBValueConverterProvider valueConverter = new CockroachDBValueConverterProvider(connectorConfig.binaryHandlingMode());
        schema = new CockroachDBSchema(taskContext, topicNamingStrategy, valueConverter);
        try {
            schema.initialize(connectorConfig);
        }
        catch (Exception e) {
            throw new RuntimeException("Failed to initialize CockroachDB schema", e);
        }

        final CockroachDBPartitionProvider partitionProvider = new CockroachDBPartitionProvider(connectorConfig.getLogicalName());
        final CockroachDBOffsetContext.Loader offsetLoader = new CockroachDBOffsetContext.Loader(connectorConfig);
        final Offsets<CockroachDBPartition, CockroachDBOffsetContext> previousOffsets = getSinglePartitionPreviousOffsets(
                partitionProvider, offsetLoader);

        final MainConnectionProvidingConnectionFactory<CockroachDBConnection> connectionFactory = new DefaultMainConnectionProvidingConnectionFactory<>(
                () -> new CockroachDBConnection(connectorConfig));

        // Manual Bean Registration
        beanRegistryJdbcConnection = connectionFactory.newConnection();
        connectorConfig.getBeanRegistry().add(StandardBeanNames.CONFIGURATION, config);
        connectorConfig.getBeanRegistry().add(StandardBeanNames.CONNECTOR_CONFIG, connectorConfig);
        connectorConfig.getBeanRegistry().add(StandardBeanNames.DATABASE_SCHEMA, schema);
        connectorConfig.getBeanRegistry().add(StandardBeanNames.JDBC_CONNECTION, beanRegistryJdbcConnection);
        connectorConfig.getBeanRegistry().add(StandardBeanNames.VALUE_CONVERTER, valueConverter);
        connectorConfig.getBeanRegistry().add(StandardBeanNames.OFFSETS, previousOffsets);
        connectorConfig.getBeanRegistry().add(StandardBeanNames.CDC_SOURCE_TASK_CONTEXT, taskContext);

        this.queue = new ChangeEventQueue.Builder<DataChangeEvent>()
                .pollInterval(connectorConfig.getPollInterval())
                .pollDispatchInterval(connectorConfig.getPollDispatchInterval())
                .maxBatchSize(connectorConfig.getMaxBatchSize())
                .maxQueueSize(connectorConfig.getMaxQueueSize())
                .maxQueueSizeInBytes(connectorConfig.getMaxQueueSizeInBytes())
                .queueProvider(connectorConfig.getServiceRegistry().tryGetService(QueueProviderService.class).getQueueProvider())
                .loggingContextSupplier(() -> taskContext.configureLoggingContext(CONTEXT_NAME))
                .build();

        final ErrorHandler previousErrorHandler = this.errorHandler;
        this.errorHandler = new CockroachDBErrorHandler(connectorConfig, queue, previousErrorHandler);

        final CockroachDBEventMetadataProvider metadataProvider = new CockroachDBEventMetadataProvider();

        final SignalProcessor<CockroachDBPartition, CockroachDBOffsetContext> signalProcessor = new SignalProcessor<>(
                CockroachDBConnector.class, connectorConfig, Map.of(),
                getAvailableSignalChannels(),
                DocumentReader.defaultReader(),
                previousOffsets);

        final EventDispatcher<CockroachDBPartition, TableId> dispatcher = new EventDispatcher<>(
                connectorConfig,
                topicNamingStrategy,
                schema,
                queue,
                connectorConfig.getTableFilters().dataCollectionFilter(),
                new CockroachDBChangeEventCreator(),
                metadataProvider,
                schemaNameAdjuster,
                signalProcessor,
                new DebeziumHeaderProducer(taskContext));

        final CockroachDBChangeEventSourceFactory changeEventSourceFactory = new CockroachDBChangeEventSourceFactory(
                connectorConfig, dispatcher, schema, clock);

        NotificationService<CockroachDBPartition, CockroachDBOffsetContext> notificationService = new NotificationService<>(
                getNotificationChannels(),
                connectorConfig,
                SchemaFactory.get(),
                dispatcher::enqueueNotification);

        LoggingContext.PreviousContext previousContext = taskContext.configureLoggingContext(CONTEXT_NAME);

        try {
            ChangeEventSourceCoordinator<CockroachDBPartition, CockroachDBOffsetContext> coordinator = new ChangeEventSourceCoordinator<>(
                    previousOffsets,
                    errorHandler,
                    CockroachDBConnector.class,
                    connectorConfig,
                    changeEventSourceFactory,
                    new DefaultChangeEventSourceMetricsFactory<>(),
                    dispatcher,
                    schema,
                    signalProcessor,
                    notificationService,
                    null);

            coordinator.start(taskContext, this.queue, metadataProvider);

            return coordinator;
        }
        finally {
            previousContext.restore();
        }
    }

    @Override
    protected List<SourceRecord> doPoll() throws InterruptedException {
        final List<DataChangeEvent> records = queue.poll();
        return records.stream()
                .map(DataChangeEvent::getRecord)
                .collect(Collectors.toList());
    }

    @Override
    protected Optional<ErrorHandler> getErrorHandler() {
        return Optional.ofNullable(errorHandler);
    }

    @Override
    protected void doStop() {
        LOGGER.info("Stopping CockroachDB connector task");
        try {
            if (beanRegistryJdbcConnection != null) {
                beanRegistryJdbcConnection.close();
            }
        }
        catch (SQLException e) {
            LOGGER.error("Exception while closing JDBC bean registry connection", e);
        }

        if (schema != null) {
            try {
                schema.close();
            }
            catch (Exception e) {
                LOGGER.warn("Error closing schema", e);
            }
        }
    }

    /** The configuration that is logged shows the sink URI masked (see {@link ChangefeedSinkUri}). */
    @Override
    protected Configuration withMaskedSensitiveOptions(Configuration config) {
        final Configuration masked = super.withMaskedSensitiveOptions(config);
        final String sinkUri = masked.getString(CockroachDBConnectorConfig.CHANGEFEED_SINK_URI);
        return sinkUri == null ? masked
                : masked.edit().with(CockroachDBConnectorConfig.CHANGEFEED_SINK_URI, ChangefeedSinkUri.mask(sinkUri)).build();
    }

    @Override
    protected Map<String, String> getMaskedConfigurationMap(Map<String, String> props) {
        final Map<String, String> masked = new HashMap<>(super.getMaskedConfigurationMap(props));
        masked.computeIfPresent(CockroachDBConnectorConfig.CHANGEFEED_SINK_URI.name(), (name, uri) -> ChangefeedSinkUri.mask(uri));
        return masked;
    }

    @Override
    protected Iterable<Field> getAllConfigurationFields() {
        return CockroachDBConnectorConfig.ALL_FIELDS;
    }

    @Override
    protected String connectorName() {
        return Module.name();
    }

}
