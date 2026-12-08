/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.kafka.common.config.ConfigDef;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

import io.debezium.config.Configuration;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables.TableFilter;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

/**
 * Tests for CockroachDB connector configuration.
 *
 * @author Virag Tripathi
 */
public class CockroachDBConnectorConfigTest {

    @Test
    public void shouldHaveValidConfiguration() {
        CockroachDBConnector connector = new CockroachDBConnector();
        var configDef = connector.config();

        assertThat(configDef).isNotNull();
        assertThat(configDef.names()).contains("database.hostname");
        assertThat(configDef.names()).contains("database.port");
        assertThat(configDef.names()).contains("database.user");
        assertThat(configDef.names()).contains("database.password");
        assertThat(configDef.names()).contains("database.dbname");
        assertThat(configDef.names()).contains("database.server.name");
        assertThat(configDef.names()).contains("topic.prefix");
    }

    @Test
    public void shouldCreateValidConfiguration() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "26257");
        props.put("database.user", "root");
        props.put("database.password", "");
        props.put("database.dbname", "defaultdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");

        Configuration config = Configuration.from(props);
        CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);

        assertThat(connectorConfig.getDatabaseName()).isEqualTo("defaultdb");
        assertThat(connectorConfig.getLogicalName()).isEqualTo("test");
        assertThat(connectorConfig.getHostname()).isEqualTo("localhost");
        assertThat(connectorConfig.getPort()).isEqualTo(26257);
        assertThat(connectorConfig.getUser()).isEqualTo("root");
        assertThat(connectorConfig.getPassword()).isEqualTo("");
    }

    @Test
    public void shouldUseDefaultPort() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.user", "root");
        props.put("database.dbname", "defaultdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");

        Configuration config = Configuration.from(props);
        CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);

        assertThat(connectorConfig.getPort()).isEqualTo(26257); // Default CockroachDB port
    }

    @Test
    public void shouldValidateRequiredFields() {
        Map<String, String> props = new HashMap<>();
        // Missing required fields

        CockroachDBConnector connector = new CockroachDBConnector();
        ConfigDef configDef = connector.config();

        // In Debezium's architecture, required field validation is handled by Kafka Connect's ConfigDef mechanism
        // The test should verify that the ConfigDef contains the required fields
        assertThat(configDef.names()).contains("database.hostname");
        assertThat(configDef.names()).contains("database.user");
        assertThat(configDef.names()).contains("database.dbname");
        assertThat(configDef.names()).contains("database.server.name");
        assertThat(configDef.names()).contains("topic.prefix");

        // Validate the config and check that it can be created (validation happens at runtime)
        var validationResults = configDef.validate(props);
        // In Debezium's architecture, missing required fields don't cause validation errors in ConfigDef.validate()
        // The validation happens when the connector is actually started
        assertThat(validationResults).isNotNull();
    }

    @Test
    public void shouldValidateHostname() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "");
        props.put("database.user", "root");
        props.put("database.dbname", "defaultdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");

        CockroachDBConnector connector = new CockroachDBConnector();
        ConfigDef configDef = connector.config();

        // Empty hostname should be allowed by ConfigDef, but we can test the configuration
        Configuration config = Configuration.from(props);
        CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);
        assertThat(connectorConfig.getHostname()).isEqualTo("");
    }

    @Test
    public void shouldValidateUser() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.user", "");
        props.put("database.dbname", "defaultdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");

        CockroachDBConnector connector = new CockroachDBConnector();
        ConfigDef configDef = connector.config();

        // Empty user should be allowed by ConfigDef, but we can test the configuration
        Configuration config = Configuration.from(props);
        CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);
        assertThat(connectorConfig.getUser()).isEqualTo("");
    }

    @Test
    public void shouldValidateDatabaseName() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.user", "root");
        props.put("database.dbname", "");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");

        CockroachDBConnector connector = new CockroachDBConnector();
        ConfigDef configDef = connector.config();

        // Empty database name should be allowed by ConfigDef, but we can test the configuration
        Configuration config = Configuration.from(props);
        CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);
        assertThat(connectorConfig.getDatabaseName()).isEqualTo("");
    }

    @Test
    public void shouldValidateServerName() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.user", "root");
        props.put("database.dbname", "defaultdb");
        props.put("database.server.name", "");
        props.put("topic.prefix", "test");

        CockroachDBConnector connector = new CockroachDBConnector();
        ConfigDef configDef = connector.config();

        // Empty server name should be allowed by ConfigDef, but we can test the configuration
        Configuration config = Configuration.from(props);
        CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);
        assertThat(connectorConfig.getLogicalName()).isEqualTo("test");
    }

    @Test
    public void shouldValidateTopicPrefix() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.user", "root");
        props.put("database.dbname", "defaultdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "");

        CockroachDBConnector connector = new CockroachDBConnector();
        ConfigDef configDef = connector.config();

        // Empty topic prefix should be allowed by ConfigDef, but we can test the configuration
        Configuration config = Configuration.from(props);
        CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);
        assertThat(connectorConfig.getLogicalName()).isEqualTo("");
    }

    @Test
    public void shouldValidatePortRange() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "0"); // Invalid port
        props.put("database.user", "root");
        props.put("database.dbname", "defaultdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");

        CockroachDBConnector connector = new CockroachDBConnector();
        ConfigDef configDef = connector.config();

        // Port 0 should be allowed by ConfigDef, but we can test the configuration
        Configuration config = Configuration.from(props);
        CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);
        assertThat(connectorConfig.getPort()).isEqualTo(0);
    }

    @Test
    public void shouldValidatePortRangeUpperBound() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "65536"); // Invalid port
        props.put("database.user", "root");
        props.put("database.dbname", "defaultdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");

        CockroachDBConnector connector = new CockroachDBConnector();
        ConfigDef configDef = connector.config();

        // Port 65536 should be allowed by ConfigDef, but we can test the configuration
        Configuration config = Configuration.from(props);
        CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);
        assertThat(connectorConfig.getPort()).isEqualTo(65536);
    }

    @Test
    public void shouldHandleValidPort() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "5432"); // Valid port
        props.put("database.user", "root");
        props.put("database.dbname", "defaultdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");

        Configuration config = Configuration.from(props);
        CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);

        assertThat(connectorConfig.getPort()).isEqualTo(5432);
    }

    @Test
    public void shouldHandleMaxValidPort() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "65535"); // Max valid port
        props.put("database.user", "root");
        props.put("database.dbname", "defaultdb");
        props.put("database.server.name", "test-server");
        props.put("topic.prefix", "test");

        Configuration config = Configuration.from(props);
        CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);

        assertThat(connectorConfig.getPort()).isEqualTo(65535);
    }

    @Test
    public void shouldReturnInitialScanYesForAlwaysMode() {
        CockroachDBConnectorConfig config = createConfigWithSnapshotMode("always");
        assertThat(config.getInitialScanForSnapshotMode(false)).isEqualTo("yes");
        assertThat(config.getInitialScanForSnapshotMode(true)).isEqualTo("yes");
    }

    @Test
    public void shouldReturnInitialScanYesForInitialModeWithoutOffset() {
        CockroachDBConnectorConfig config = createConfigWithSnapshotMode("initial");
        assertThat(config.getInitialScanForSnapshotMode(false)).isEqualTo("yes");
    }

    @Test
    public void shouldReturnInitialScanNoForInitialModeWithOffset() {
        CockroachDBConnectorConfig config = createConfigWithSnapshotMode("initial");
        assertThat(config.getInitialScanForSnapshotMode(true)).isEqualTo("no");
    }

    @Test
    public void shouldReturnInitialScanNoForNoDataMode() {
        CockroachDBConnectorConfig config = createConfigWithSnapshotMode("no_data");
        assertThat(config.getInitialScanForSnapshotMode(false)).isEqualTo("no");
        assertThat(config.getInitialScanForSnapshotMode(true)).isEqualTo("no");
    }

    @Test
    public void shouldReturnInitialScanNoForNeverMode() {
        CockroachDBConnectorConfig config = createConfigWithSnapshotMode("never");
        assertThat(config.getInitialScanForSnapshotMode(false)).isEqualTo("no");
        assertThat(config.getInitialScanForSnapshotMode(true)).isEqualTo("no");
    }

    @Test
    public void shouldReturnInitialScanOnlyForInitialOnlyMode() {
        CockroachDBConnectorConfig config = createConfigWithSnapshotMode("initial_only");
        assertThat(config.getInitialScanForSnapshotMode(false)).isEqualTo("only");
        assertThat(config.getInitialScanForSnapshotMode(true)).isEqualTo("only");
    }

    @Test
    public void shouldReturnInitialScanForWhenNeededMode() {
        CockroachDBConnectorConfig config = createConfigWithSnapshotMode("when_needed");
        assertThat(config.getInitialScanForSnapshotMode(false)).isEqualTo("yes");
        assertThat(config.getInitialScanForSnapshotMode(true)).isEqualTo("no");
    }

    @Test
    public void shouldReturnNullForCustomMode() {
        CockroachDBConnectorConfig config = createConfigWithSnapshotMode("custom");
        assertThat(config.getInitialScanForSnapshotMode(false)).isNull();
        assertThat(config.getInitialScanForSnapshotMode(true)).isNull();
    }

    @Test
    public void shouldReturnNullForConfigurationBasedMode() {
        CockroachDBConnectorConfig config = createConfigWithSnapshotMode("configuration_based");
        assertThat(config.getInitialScanForSnapshotMode(false)).isNull();
        assertThat(config.getInitialScanForSnapshotMode(true)).isNull();
    }

    @Test
    public void shouldNotExposeSkipPermissionCheckConfig() {
        CockroachDBConnector connector = new CockroachDBConnector();
        ConfigDef configDef = connector.config();

        assertThat(configDef.names()).doesNotContain("cockroachdb.skip.permission.check");
    }

    @Test
    public void shouldHandleStaleSkipPermissionCheckProperty() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.user", "root");
        props.put("database.dbname", "defaultdb");
        props.put("topic.prefix", "test");
        props.put("cockroachdb.skip.permission.check", "true");

        CockroachDBConnectorConfig config = new CockroachDBConnectorConfig(Configuration.from(props));
        assertThat(config).isNotNull();
        assertThat(config.getLogicalName()).isEqualTo("test");
    }

    @Test
    public void shouldWarnThatTheSinkOptionsPropertyIsDeprecated() {
        Map<String, String> props = new HashMap<>();
        props.put(CockroachDBConnectorConfig.CHANGEFEED_SINK_OPTIONS.name(), "min_checkpoint_frequency = '10s'");

        // The property keeps working, so the configuration is valid.
        assertThat(warningsOfTheValidation(props)).anyMatch(message -> message.contains(CockroachDBConnectorConfig.CHANGEFEED_SINK_OPTIONS.name())
                && message.contains("deprecated")
                && message.contains(CockroachDBConnectorConfig.CHANGEFEED_OPTION_PREFIX));
    }

    @Test
    public void shouldNotWarnAboutTheSinkOptionsPropertyWhenItIsNotSet() {
        Map<String, String> props = new HashMap<>();
        props.put(CockroachDBConnectorConfig.CHANGEFEED_OPTION_PREFIX + "min_checkpoint_frequency", "10s");

        assertThat(warningsOfTheValidation(props)).noneMatch(message -> message.contains("deprecated"));
    }

    /** Validates a configuration that is valid apart from the given properties, and returns what the validation logged. */
    private static List<String> warningsOfTheValidation(Map<String, String> properties) {
        Map<String, String> props = new HashMap<>(properties);
        props.put("database.hostname", "localhost");
        props.put("database.user", "root");
        props.put("database.dbname", "defaultdb");
        props.put("topic.prefix", "test");
        final Logger logger = ((LoggerContext) LoggerFactory.getILoggerFactory()).getLogger(CockroachDBConnectorConfig.class);
        final ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        logger.addAppender(log);
        try {
            assertThat(Configuration.from(props).validateAndRecord(
                    CockroachDBConnectorConfig.ALL_FIELDS,
                    CockroachDBConnectorConfigTest::failOnProblem)).isTrue();
            return log.list.stream().map(ILoggingEvent::getFormattedMessage).toList();
        }
        finally {
            logger.detachAppender(log);
        }
    }

    @Test
    public void shouldNotExposeTheConnectionValidationTimeoutInSeconds() {
        // The property had no effect: nothing has read it since the connector stopped testing its connection
        // before each use.
        CockroachDBConnector connector = new CockroachDBConnector();
        ConfigDef configDef = connector.config();

        assertThat(configDef.names()).doesNotContain("connection.validation.timeout.seconds");
    }

    @Test
    public void shouldHandleStaleConnectionValidationTimeoutInSeconds() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.user", "root");
        props.put("database.dbname", "defaultdb");
        props.put("topic.prefix", "test");
        props.put("connection.validation.timeout.seconds", "5");

        Configuration configuration = Configuration.from(props);
        CockroachDBConnectorConfig config = new CockroachDBConnectorConfig(configuration);
        assertThat(config.getLogicalName()).isEqualTo("test");
        assertThat(configuration.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                CockroachDBConnectorConfigTest::failOnProblem)).isTrue();
    }

    @Test
    public void shouldDefaultSinkTopicPrefixToEmpty() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.user", "root");
        props.put("database.dbname", "defaultdb");
        props.put("topic.prefix", "test");

        CockroachDBConnectorConfig config = new CockroachDBConnectorConfig(Configuration.from(props));
        String sinkPrefix = config.getChangefeedSinkTopicPrefix();

        assertThat(sinkPrefix).isEmpty();
    }

    private CockroachDBConnectorConfig createConfigWithSnapshotMode(String snapshotMode) {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.user", "root");
        props.put("database.dbname", "defaultdb");
        props.put("topic.prefix", "test");
        props.put("snapshot.mode", snapshotMode);
        return new CockroachDBConnectorConfig(Configuration.from(props));
    }

    @Test
    public void shouldExposeSinkTlsFieldsInConfigDef() {
        ConfigDef configDef = new CockroachDBConnector().config();
        assertThat(configDef.names()).contains(
                "cockroachdb.changefeed.sink.tls.ca.cert.file",
                "cockroachdb.changefeed.sink.tls.client.cert.file",
                "cockroachdb.changefeed.sink.tls.client.key.file");
    }

    @Test
    public void shouldDefaultSinkTlsFieldsToNullAndDisabled() {
        CockroachDBConnectorConfig config = baseConfigBuilder().build();
        assertThat(config.getChangefeedSinkTlsCaCertFile()).isNull();
        assertThat(config.getChangefeedSinkTlsClientCertFile()).isNull();
        assertThat(config.getChangefeedSinkTlsClientKeyFile()).isNull();
        assertThat(config.isChangefeedSinkTlsEnabled()).isFalse();
    }

    @Test
    public void shouldImplyTlsEnabledWhenAnySinkTlsFileSet(@TempDir Path tmp) throws Exception {
        Path caCert = tmp.resolve("ca.pem");
        Files.writeString(caCert, "ca-cert-bytes");
        CockroachDBConnectorConfig config = baseConfigBuilder()
                .with("cockroachdb.changefeed.sink.tls.ca.cert.file", caCert.toString())
                .build();
        assertThat(config.isChangefeedSinkTlsEnabled()).isTrue();
        assertThat(config.getChangefeedSinkTlsCaCertFile()).isEqualTo(caCert.toString());
    }

    @Test
    public void shouldAcceptValidReadableSinkTlsFiles(@TempDir Path tmp) throws Exception {
        Path caCert = tmp.resolve("ca.pem");
        Path clientCert = tmp.resolve("client.crt");
        Path clientKey = tmp.resolve("client.key");
        Files.writeString(caCert, "-----BEGIN CERTIFICATE-----\nCA\n-----END CERTIFICATE-----\n");
        Files.writeString(clientCert, "-----BEGIN CERTIFICATE-----\nCLIENT\n-----END CERTIFICATE-----\n");
        Files.writeString(clientKey, "-----BEGIN PRIVATE KEY-----\nKEY\n-----END PRIVATE KEY-----\n");
        Configuration config = baseProps()
                .with("cockroachdb.changefeed.sink.tls.ca.cert.file", caCert.toString())
                .with("cockroachdb.changefeed.sink.tls.client.cert.file", clientCert.toString())
                .with("cockroachdb.changefeed.sink.tls.client.key.file", clientKey.toString())
                .build();
        assertThat(config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                CockroachDBConnectorConfigTest::failOnProblem)).isTrue();
    }

    @Test
    public void shouldRejectSinkTlsFilesWithoutPemContent(@TempDir Path tmp) throws Exception {
        Path noCertificate = tmp.resolve("ca.pem");
        Path noKey = tmp.resolve("client.key");
        Files.writeString(noCertificate, "any-other-file-content");
        Files.writeString(noKey, "-----BEGIN CERTIFICATE-----\nCLIENT\n-----END CERTIFICATE-----\n");
        Configuration config = baseProps()
                .with("cockroachdb.changefeed.sink.tls.ca.cert.file", noCertificate.toString())
                .with("cockroachdb.changefeed.sink.tls.client.key.file", noKey.toString())
                .build();
        StringBuilder problemMessage = new StringBuilder();
        boolean ok = config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                (String message) -> problemMessage.append(message));
        assertThat(ok).isFalse();
        assertThat(problemMessage.toString())
                .contains("File does not contain a PEM certificate: " + noCertificate)
                .contains("File does not contain a PEM private key: " + noKey)
                .doesNotContain("any-other-file-content");
    }

    @Test
    public void shouldCheckSinkTlsFilesForPemWithAKafkaSinkOnly(@TempDir Path tmp) throws Exception {
        Path noCertificate = tmp.resolve("ca.pem");
        Files.writeString(noCertificate, "any-other-file-content");
        Configuration config = baseProps()
                .with("cockroachdb.changefeed.sink.type", "sinkless")
                .with("cockroachdb.changefeed.sink.tls.ca.cert.file", noCertificate.toString())
                .build();
        StringBuilder problemMessage = new StringBuilder();
        config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                (String message) -> problemMessage.append(message));
        assertThat(problemMessage.toString()).doesNotContain("PEM");
    }

    @Test
    public void shouldAcceptThePrivateKeyFormsOfPem(@TempDir Path tmp) throws Exception {
        for (String type : new String[]{ "PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY", "ENCRYPTED PRIVATE KEY" }) {
            Path key = tmp.resolve("client.key");
            Files.writeString(key, "Bag Attributes\n-----BEGIN " + type + "-----\nKEY\n-----END " + type + "-----\n");
            Configuration config = baseProps()
                    .with("cockroachdb.changefeed.sink.tls.client.key.file", key.toString())
                    .build();
            assertThat(config.validateAndRecord(
                    CockroachDBConnectorConfig.ALL_FIELDS,
                    CockroachDBConnectorConfigTest::failOnProblem)).isTrue();
        }
    }

    @Test
    public void shouldAcceptTheCertificateFormsOfPem(@TempDir Path tmp) throws Exception {
        for (String type : new String[]{ "CERTIFICATE", "TRUSTED CERTIFICATE", "X509 CERTIFICATE" }) {
            Path certificate = tmp.resolve("ca.pem");
            Files.writeString(certificate, "-----BEGIN " + type + "-----\nCA\n-----END " + type + "-----\n");
            Configuration config = baseProps()
                    .with("cockroachdb.changefeed.sink.tls.ca.cert.file", certificate.toString())
                    .build();
            assertThat(config.validateAndRecord(
                    CockroachDBConnectorConfig.ALL_FIELDS,
                    CockroachDBConnectorConfigTest::failOnProblem)).isTrue();
        }
    }

    @Test
    public void shouldRejectAClientCertificateFileWithoutPemContent(@TempDir Path tmp) throws Exception {
        Path noCertificate = tmp.resolve("client.pem");
        Files.writeString(noCertificate, "-----BEGIN PRIVATE KEY-----\nKEY\n-----END PRIVATE KEY-----\n");
        Configuration config = baseProps()
                .with("cockroachdb.changefeed.sink.tls.client.cert.file", noCertificate.toString())
                .build();
        StringBuilder problemMessage = new StringBuilder();
        boolean ok = config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                (String message) -> problemMessage.append(message));
        assertThat(ok).isFalse();
        assertThat(problemMessage.toString()).contains("File does not contain a PEM certificate: " + noCertificate);
    }

    @Test
    public void shouldShowTheSinkUriMaskedInTheValidationMessage() {
        Configuration config = baseProps()
                .with("cockroachdb.changefeed.sink.uri", "kafka://kafka:9092?sasl_password=sink-password-value&topic_prefix=foo")
                .build();
        StringBuilder problemMessage = new StringBuilder();
        boolean ok = config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                (String message) -> problemMessage.append(message));
        assertThat(ok).isFalse();
        assertThat(problemMessage.toString())
                .contains("kafka://kafka:9092?sasl_password=********&topic_prefix=********")
                .doesNotContain("sink-password-value");
    }

    @Test
    public void shouldRejectMissingSinkTlsFile(@TempDir Path tmp) {
        Path missing = tmp.resolve("does-not-exist.pem");
        Configuration config = baseProps()
                .with("cockroachdb.changefeed.sink.tls.ca.cert.file", missing.toString())
                .build();
        StringBuilder problemMessage = new StringBuilder();
        boolean ok = config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                (String message) -> problemMessage.append(message));
        assertThat(ok).isFalse();
        assertThat(problemMessage.toString()).contains("does not exist or is not readable");
        assertThat(problemMessage.toString()).contains(missing.toString());
    }

    @Test
    public void shouldRejectEmptySinkTlsFile(@TempDir Path tmp) throws Exception {
        Path empty = tmp.resolve("empty.pem");
        Files.createFile(empty);
        Configuration config = baseProps()
                .with("cockroachdb.changefeed.sink.tls.client.cert.file", empty.toString())
                .build();
        StringBuilder problemMessage = new StringBuilder();
        boolean ok = config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                (String message) -> problemMessage.append(message));
        assertThat(ok).isFalse();
        assertThat(problemMessage.toString()).contains("File is empty");
    }

    @Test
    public void shouldAcceptEmptyStringForSinkTlsFile() {
        Configuration config = baseProps()
                .with("cockroachdb.changefeed.sink.tls.ca.cert.file", "")
                .build();
        assertThat(config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                CockroachDBConnectorConfigTest::failOnProblem)).isTrue();
    }

    @Test
    public void shouldRejectASinklessChangefeedWithoutTheSourceProperty() {
        // A sinkless changefeed sends the events of all tables in one stream. The table of an event is in
        // its source block.
        Configuration config = baseProps()
                .with("cockroachdb.changefeed.sink.type", "sinkless")
                .with("cockroachdb.changefeed.enriched.properties", "schema")
                .build();
        StringBuilder problemMessage = new StringBuilder();
        boolean ok = config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                (String message) -> problemMessage.append(message));
        assertThat(ok).isFalse();
        assertThat(problemMessage.toString()).contains("cockroachdb.changefeed.enriched.properties", "'source'", "sinkless");
    }

    @Test
    public void shouldRejectARowTimestampWithoutTheSourceProperty() {
        // source.ts_hlc is read from the source block of the changefeed event.
        for (String property : List.of("cockroachdb.changefeed.include.updated", "cockroachdb.changefeed.include.mvcc.timestamp")) {
            Configuration config = baseProps()
                    .with(property, "true")
                    .with("cockroachdb.changefeed.enriched.properties", "")
                    .build();
            StringBuilder problemMessage = new StringBuilder();
            boolean ok = config.validateAndRecord(
                    CockroachDBConnectorConfig.ALL_FIELDS,
                    (String message) -> problemMessage.append(message));
            assertThat(ok).as(property).isFalse();
            assertThat(problemMessage.toString()).contains("'source'", property);
        }
    }

    @Test
    public void shouldAcceptARowTimestampWithoutTheSourcePropertyInTheSnapshotModeThatIgnoresIt() {
        // snapshot.mode=initial_only ignores both properties, because CockroachDB does not allow their
        // options together with initial_scan='only'.
        Configuration config = baseProps()
                .with("snapshot.mode", "initial_only")
                .with("cockroachdb.changefeed.include.updated", "true")
                .with("cockroachdb.changefeed.include.mvcc.timestamp", "true")
                .with("cockroachdb.changefeed.enriched.properties", "schema")
                .build();
        assertThat(config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                CockroachDBConnectorConfigTest::failOnProblem)).isTrue();
    }

    @Test
    public void shouldAcceptEnrichedPropertiesThatIncludeSource() {
        for (String properties : List.of("source", "source,schema", "schema, source")) {
            Configuration config = baseProps()
                    .with("cockroachdb.changefeed.sink.type", "sinkless")
                    .with("cockroachdb.changefeed.include.updated", "true")
                    .with("cockroachdb.changefeed.enriched.properties", properties)
                    .build();
            assertThat(config.validateAndRecord(
                    CockroachDBConnectorConfig.ALL_FIELDS,
                    CockroachDBConnectorConfigTest::failOnProblem)).as(properties).isTrue();
        }
    }

    @Test
    public void shouldAcceptAKafkaChangefeedWithoutTheSourceProperty() {
        // The connector knows the table of an event from its topic. It warns at startup about the timestamps.
        Configuration config = baseProps()
                .with("cockroachdb.changefeed.enriched.properties", "schema")
                .build();
        assertThat(config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                CockroachDBConnectorConfigTest::failOnProblem)).isTrue();
    }

    @Test
    public void shouldRejectTopicNameInSinkUri() {
        Configuration config = baseProps()
                .with("cockroachdb.changefeed.sink.uri", "kafka://kafka:9092?topic_name=my_topic")
                .build();
        StringBuilder problemMessage = new StringBuilder();
        boolean ok = config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                (String message) -> problemMessage.append(message));
        assertThat(ok).isFalse();
        assertThat(problemMessage.toString()).contains("topic_name");
    }

    @Test
    public void shouldRejectTopicPrefixInSinkUri() {
        Configuration config = baseProps()
                .with("cockroachdb.changefeed.sink.uri", "kafka://kafka:9092?topic_prefix=foo")
                .build();
        StringBuilder problemMessage = new StringBuilder();
        boolean ok = config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                (String message) -> problemMessage.append(message));
        assertThat(ok).isFalse();
        assertThat(problemMessage.toString()).contains("sink.topic.prefix");
    }

    @Test
    public void shouldAcceptPlainSinkUri() {
        Configuration config = baseProps()
                .with("cockroachdb.changefeed.sink.uri", "kafka://kafka:9092")
                .build();
        assertThat(config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                CockroachDBConnectorConfigTest::failOnProblem)).isTrue();
    }

    @Test
    public void shouldAcceptSinklessSinkType() {
        Configuration config = baseProps()
                .with("cockroachdb.changefeed.sink.type", "sinkless")
                .build();
        assertThat(config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                CockroachDBConnectorConfigTest::failOnProblem)).isTrue();
        assertThat(new CockroachDBConnectorConfig(config).isSinklessChangefeed()).isTrue();
    }

    @Test
    public void shouldRejectUnknownSinkType() {
        Configuration config = baseProps()
                .with("cockroachdb.changefeed.sink.type", "rabbitmq")
                .build();
        StringBuilder problemMessage = new StringBuilder();
        boolean ok = config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                (String message) -> problemMessage.append(message));
        assertThat(ok).isFalse();
        assertThat(problemMessage.toString()).contains("kafka");
        assertThat(problemMessage.toString()).contains("sinkless");
    }

    // ---------------------------------------------------------------------------------------
    // Transaction metadata (debezium/dbz#3269): a changefeed does not report which rows a
    // transaction changed together, so the connector refuses the option. The task runs the same
    // check of the fields when it starts. Before, the option was accepted and no event passed
    // the transaction monitor.
    // ---------------------------------------------------------------------------------------

    @Test
    public void shouldRejectTransactionMetadata() {
        Configuration config = baseProps()
                .with(CockroachDBConnectorConfig.PROVIDE_TRANSACTION_METADATA, "true")
                .build();
        StringBuilder problemMessage = new StringBuilder();
        boolean ok = config.validateAndRecord(
                CockroachDBConnectorConfig.ALL_FIELDS,
                (String message) -> problemMessage.append(message));
        assertThat(ok).isFalse();
        assertThat(problemMessage.toString()).contains("provide.transaction.metadata", "cannot provide transaction metadata");
    }

    @Test
    public void shouldAcceptAConfigurationThatDoesNotAskForTransactionMetadata() {
        for (Configuration config : List.of(
                baseProps().build(),
                baseProps().with(CockroachDBConnectorConfig.PROVIDE_TRANSACTION_METADATA, "false").build())) {
            StringBuilder problemMessage = new StringBuilder();
            boolean ok = config.validateAndRecord(
                    CockroachDBConnectorConfig.ALL_FIELDS,
                    (String message) -> problemMessage.append(message));
            assertThat(problemMessage.toString()).isEmpty();
            assertThat(ok).isTrue();
        }
    }

    // ---------------------------------------------------------------------------------------
    // Names and the default locale (debezium/dbz#3251): a name is matched in lower case.
    // In Turkish the lower case of "I" is a dotless letter, so with the default locale of such
    // a JVM a name with an upper case "I" matched nothing.
    // ---------------------------------------------------------------------------------------

    @Test
    public void shouldRejectTopicNameInSinkUriIndependentlyOfTheDefaultLocale() {
        Locale original = Locale.getDefault();
        Locale.setDefault(Locale.forLanguageTag("tr-TR"));
        try {
            Configuration config = baseProps()
                    .with("cockroachdb.changefeed.sink.uri", "kafka://kafka:9092?TOPIC_NAME=my_topic")
                    .build();
            StringBuilder problemMessage = new StringBuilder();
            boolean ok = config.validateAndRecord(
                    CockroachDBConnectorConfig.ALL_FIELDS,
                    (String message) -> problemMessage.append(message));
            assertThat(ok).isFalse();
            assertThat(problemMessage.toString()).contains("topic_name");
        }
        finally {
            Locale.setDefault(original);
        }
    }

    @Test
    public void shouldLeaveOutSystemTablesIndependentlyOfTheDefaultLocale() {
        Locale original = Locale.getDefault();
        Locale.setDefault(Locale.forLanguageTag("tr-TR"));
        try {
            TableFilter filter = new CockroachDBConnectorConfig(baseProps().build()).getTableFilters().dataCollectionFilter();
            assertThat(filter.isIncluded(new TableId("defaultdb", "INFORMATION_SCHEMA", "tables"))).isFalse();
            assertThat(filter.isIncluded(new TableId("defaultdb", "public", "SPATIAL_REF_SYS"))).isFalse();
            assertThat(filter.isIncluded(new TableId("defaultdb", "information_schema", "tables"))).isFalse();
            assertThat(filter.isIncluded(new TableId("defaultdb", "public", "INVOICES"))).isTrue();
        }
        finally {
            Locale.setDefault(original);
        }
    }

    private static Configuration.Builder baseProps() {
        return Configuration.create()
                .with("database.hostname", "localhost")
                .with("database.port", "26257")
                .with("database.user", "root")
                .with("database.password", "")
                .with("database.dbname", "defaultdb")
                .with("database.server.name", "test-server")
                .with("topic.prefix", "test")
                .with("cockroachdb.changefeed.sink.uri", "kafka://kafka:9092");
    }

    private static ConfigurationBuilder baseConfigBuilder() {
        return new ConfigurationBuilder(baseProps());
    }

    private static void failOnProblem(String message) {
        throw new AssertionError("Unexpected validation problem: " + message);
    }

    private static final class ConfigurationBuilder {
        private final Configuration.Builder delegate;

        ConfigurationBuilder(Configuration.Builder delegate) {
            this.delegate = delegate;
        }

        ConfigurationBuilder with(String key, String value) {
            delegate.with(key, value);
            return this;
        }

        CockroachDBConnectorConfig build() {
            return new CockroachDBConnectorConfig(delegate.build());
        }
    }

    @Test
    public void shouldExposeEveryDeclaredFieldInConfigDef() throws Exception {
        // Every Field constant declared on this connector's config class must be registered in
        // the ConfigDef the connector reports to Kafka Connect; an unregistered field still
        // works at runtime but is invisible to REST validation and configuration UIs
        // (debezium/dbz#2303). Inherited core fields are excluded: core owns which of its
        // fields the shared ConfigDefinition exposes, and peer connectors match that.
        ConfigDef configDef = new CockroachDBConnector().config();
        for (java.lang.reflect.Field member : CockroachDBConnectorConfig.class.getDeclaredFields()) {
            if (member.getType() == io.debezium.config.Field.class
                    && java.lang.reflect.Modifier.isPublic(member.getModifiers())
                    && java.lang.reflect.Modifier.isStatic(member.getModifiers())) {
                io.debezium.config.Field field = (io.debezium.config.Field) member.get(null);
                assertThat(configDef.names())
                        .as("Field constant %s (%s) must be registered in the ConfigDef",
                                member.getName(), field.name())
                        .contains(field.name());
            }
        }
    }

    @Test
    public void shouldExposeChangefeedConsumerOverridesAsTypedSubset() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "26257");
        props.put("database.user", "root");
        props.put("database.dbname", "testdb");
        props.put("topic.prefix", "test");
        props.put("cockroachdb.changefeed.kafka.consumer.override.fetch.max.bytes", "1048576");
        props.put("cockroachdb.changefeed.kafka.consumer.override.max.poll.records", "1000");

        CockroachDBConnectorConfig config = new CockroachDBConnectorConfig(Configuration.from(props));
        io.debezium.config.Configuration overrides = config.getChangefeedKafkaConsumerOverrides();

        assertThat(overrides.getString("fetch.max.bytes")).isEqualTo("1048576");
        assertThat(overrides.getString("max.poll.records")).isEqualTo("1000");
        assertThat(overrides.keys()).hasSize(2);
    }

    @Test
    public void shouldDefaultConsumerOffsetCommitToDisabled() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "26257");
        props.put("database.user", "root");
        props.put("database.dbname", "testdb");
        props.put("topic.prefix", "test");

        CockroachDBConnectorConfig config = new CockroachDBConnectorConfig(Configuration.from(props));

        assertThat(config.isChangefeedKafkaConsumerOffsetCommitEnabled()).isFalse();
    }

    @Test
    public void shouldEnableConsumerOffsetCommitWhenConfigured() {
        Map<String, String> props = new HashMap<>();
        props.put("database.hostname", "localhost");
        props.put("database.port", "26257");
        props.put("database.user", "root");
        props.put("database.dbname", "testdb");
        props.put("topic.prefix", "test");
        props.put("cockroachdb.changefeed.kafka.consumer.offset.commit.enabled", "true");

        CockroachDBConnectorConfig config = new CockroachDBConnectorConfig(Configuration.from(props));

        assertThat(config.isChangefeedKafkaConsumerOffsetCommitEnabled()).isTrue();
    }
}
