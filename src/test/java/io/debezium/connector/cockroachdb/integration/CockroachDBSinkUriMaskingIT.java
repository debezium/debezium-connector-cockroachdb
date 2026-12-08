/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb.integration;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.common.metrics.PluginMetrics;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import org.testcontainers.cockroachdb.CockroachContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import io.debezium.connector.cockroachdb.CockroachDBConnectorTask;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.read.ListAppender;

/**
 * The log and the failure of the task show the sink URI masked, also when an error message of CockroachDB
 * repeats the statement. A sink TLS file without PEM content is refused when the task starts.
 */
@Testcontainers
public class CockroachDBSinkUriMaskingIT {

    private static final String DATABASE_NAME = "masking_db";
    private static final String PASSWORD = "sink-password-value";
    private static final String SINK_URI = "kafka://nohost.invalid:9092?sasl_enabled=true&sasl_user=app&sasl_password=" + PASSWORD
            + "&sasl_mechanism=PLAIN";
    private static final String MASKED_SINK_URI = "kafka://nohost.invalid:9092?sasl_enabled=********&sasl_user=********"
            + "&sasl_password=********&sasl_mechanism=********";
    private static final String FILE_CONTENT = "content-of-a-file-that-is-no-certificate";
    private static final String CONNECTOR_LOGGER = "io.debezium.connector.cockroachdb";

    @Container
    private static final CockroachContainer cockroachdb = new CockroachContainer(CockroachDBTestImage.NAME);

    private CockroachDBConnectorTask task;
    private ListAppender<ILoggingEvent> log;
    private Logger rootLogger;
    private Logger connectorLogger;
    private Level connectorLevel;

    @BeforeEach
    public void setUp() throws Exception {
        final String defaultJdbcUrl = cockroachdb.getJdbcUrl().replace("/postgres", "/defaultdb");
        try (Connection connection = DriverManager.getConnection(defaultJdbcUrl, cockroachdb.getUsername(), cockroachdb.getPassword());
                Statement stmt = connection.createStatement()) {
            stmt.execute("SET CLUSTER SETTING kv.rangefeed.enabled = true");
            stmt.execute("CREATE DATABASE IF NOT EXISTS " + DATABASE_NAME);
            stmt.execute("CREATE TABLE IF NOT EXISTS " + DATABASE_NAME + ".public.orders (id INT PRIMARY KEY, v STRING)");
        }
        final LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
        rootLogger = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        connectorLogger = context.getLogger(CONNECTOR_LOGGER);
        connectorLevel = connectorLogger.getLevel();
        // The statement of the changefeed is logged at DEBUG.
        connectorLogger.setLevel(Level.DEBUG);
        log = new ListAppender<>();
        log.start();
        rootLogger.addAppender(log);
    }

    @AfterEach
    public void tearDown() {
        if (task != null) {
            task.stop();
        }
        rootLogger.detachAppender(log);
        connectorLogger.setLevel(connectorLevel);
    }

    @Test
    public void shouldMaskTheSinkUriInTheLogAndInTheFailure() throws Exception {
        final Map<String, String> config = config();
        // No SQL, so that CockroachDB refuses the statement with a syntax error and repeats it.
        config.put("cockroachdb.changefeed.sink.options", "garbage here");

        final List<String> failure = startAndPollUntilFailure(config);

        assertThat(failure).as("The failure of the task").anyMatch(text -> text.contains("garbage"));
        assertThat(failure).as("The failure of the task").anyMatch(text -> text.contains(MASKED_SINK_URI));
        assertThat(failure).as("The failure of the task").noneMatch(text -> text.contains(PASSWORD));
        final List<String> logged = logged();
        assertThat(logged).as("The log").anyMatch(text -> text.contains("cockroachdb.changefeed.sink.uri = " + MASKED_SINK_URI));
        assertThat(logged).as("The log").anyMatch(text -> text.contains("Changefeed query:") && text.contains(MASKED_SINK_URI));
        assertThat(logged).as("The log").noneMatch(text -> text.contains(PASSWORD));
    }

    @Test
    public void shouldMaskASinkUriThatCockroachDBCannotParse() throws Exception {
        final Map<String, String> config = config();
        // A value that is read from a file can end with a line break, which CockroachDB refuses in a URI.
        config.put("cockroachdb.changefeed.sink.uri", SINK_URI + "\n");

        final List<String> failure = startAndPollUntilFailure(config);

        assertThat(failure).as("The failure of the task").anyMatch(text -> text.contains("sasl_password=********"));
        assertThat(failure).as("The failure of the task").noneMatch(text -> text.contains(PASSWORD));
        assertThat(logged()).as("The log").noneMatch(text -> text.contains(PASSWORD));
    }

    @Test
    public void shouldRefuseSinkTlsFilesWithoutPemContent(@TempDir Path directory) throws Exception {
        final Map<String, String> config = config();
        for (String property : List.of("cockroachdb.changefeed.sink.tls.ca.cert.file", "cockroachdb.changefeed.sink.tls.client.cert.file",
                "cockroachdb.changefeed.sink.tls.client.key.file")) {
            final Path file = directory.resolve(property + ".txt");
            Files.writeString(file, FILE_CONTENT);
            config.put(property, file.toString());
        }

        final List<String> failure = startAndPollUntilFailure(config);

        assertThat(failure).as("The failure of the task").isNotEmpty();
        final String encoded = Base64.getEncoder().encodeToString(FILE_CONTENT.substring(0, 39).getBytes(StandardCharsets.UTF_8));
        final List<String> texts = new ArrayList<>(failure);
        texts.addAll(logged());
        assertThat(texts).anyMatch(text -> text.contains("File does not contain a PEM certificate"));
        assertThat(texts).anyMatch(text -> text.contains("File does not contain a PEM private key"));
        assertThat(texts).noneMatch(text -> text.contains(FILE_CONTENT) || text.contains(encoded)
                || text.contains(URLEncoder.encode(encoded, StandardCharsets.UTF_8)));
        assertThat(texts).noneMatch(text -> text.contains(PASSWORD));
    }

    /** Starts the task and polls it until it fails. Returns the messages of the failure and of its causes. */
    private List<String> startAndPollUntilFailure(Map<String, String> config) throws InterruptedException {
        task = new CockroachDBConnectorTask();
        task.initialize(taskContext());
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final CountDownLatch started = new CountDownLatch(1);
        final Thread starter = new Thread(() -> {
            try {
                task.start(config);
            }
            catch (Throwable e) {
                failure.set(e);
            }
            started.countDown();
        });
        starter.setDaemon(true);
        starter.start();
        assertThat(started.await(60, TimeUnit.SECONDS)).as("The task start returns").isTrue();
        for (int i = 0; i < 60 && failure.get() == null; i++) {
            try {
                task.poll();
            }
            catch (Exception e) {
                failure.set(e);
            }
            Thread.sleep(500);
        }
        final List<String> messages = new ArrayList<>();
        for (Throwable t = failure.get(); t != null && messages.size() < 20; t = t.getCause()) {
            messages.add(String.valueOf(t.getMessage()));
        }
        return messages;
    }

    /** Every log event as one text: its message and the messages of its exception and the causes. */
    private List<String> logged() {
        final List<String> texts = new ArrayList<>();
        for (ILoggingEvent event : new ArrayList<>(log.list)) {
            final StringBuilder text = new StringBuilder(String.valueOf(event.getFormattedMessage()));
            for (IThrowableProxy proxy = event.getThrowableProxy(); proxy != null; proxy = proxy.getCause()) {
                text.append(" | ").append(proxy.getMessage());
            }
            texts.add(text.toString());
        }
        return texts;
    }

    private Map<String, String> config() {
        final Map<String, String> config = new HashMap<>();
        config.put("name", "masking");
        config.put("connector.class", "io.debezium.connector.cockroachdb.CockroachDBConnector");
        config.put("database.hostname", cockroachdb.getHost());
        config.put("database.port", String.valueOf(cockroachdb.getMappedPort(26257)));
        config.put("database.user", cockroachdb.getUsername());
        config.put("database.password", cockroachdb.getPassword());
        config.put("database.dbname", DATABASE_NAME);
        config.put("database.sslmode", "disable");
        config.put("topic.prefix", "masking");
        config.put("table.include.list", "public.orders");
        config.put("cockroachdb.changefeed.sink.type", "kafka");
        config.put("cockroachdb.changefeed.sink.uri", SINK_URI);
        config.put("cockroachdb.changefeed.kafka.bootstrap.servers", "nohost.invalid:9092");
        config.put("connection.max.retries", "1");
        config.put("connection.retry.delay.ms", "100");
        config.put("offset.storage", "org.apache.kafka.connect.storage.MemoryOffsetBackingStore");
        return config;
    }

    private static SourceTaskContext taskContext() {
        return new SourceTaskContext() {
            @Override
            public Map<String, String> configs() {
                return new HashMap<>();
            }

            @Override
            public OffsetStorageReader offsetStorageReader() {
                return new OffsetStorageReader() {
                    @Override
                    public <T> Map<String, Object> offset(Map<String, T> partition) {
                        return null;
                    }

                    @Override
                    public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
                        return new HashMap<>();
                    }
                };
            }

            @Override
            public PluginMetrics pluginMetrics() {
                return null;
            }
        };
    }
}
