/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;

/**
 * Tests for CockroachDB connector task.
 *
 * @author Virag Tripathi
 */
public class CockroachDBConnectorTaskTest {

    @Test
    public void shouldHaveCorrectVersion() {
        CockroachDBConnectorTask task = new CockroachDBConnectorTask();
        String version = task.version();

        assertThat(version).isNotNull();
        assertThat(version).isNotEmpty();
    }

    @Test
    public void shouldExtendBaseSourceTask() {
        CockroachDBConnectorTask task = new CockroachDBConnectorTask();
        assertThat(task).isInstanceOf(io.debezium.connector.common.BaseSourceTask.class);
    }

    @Test
    public void shouldMaskTheSinkUriInTheConfigurationThatIsLogged() {
        final CockroachDBConnectorTask task = new CockroachDBConnectorTask();
        final Map<String, String> props = Map.of(
                "cockroachdb.changefeed.sink.uri", "kafka://broker:9093?sasl_user=app&sasl_password=s3cret",
                "database.password", "dbs3cret",
                "database.hostname", "db");

        final Configuration logged = task.withMaskedSensitiveOptions(Configuration.from(props));

        assertThat(logged.getString("cockroachdb.changefeed.sink.uri")).isEqualTo("kafka://broker:9093?sasl_user=********&sasl_password=********");
        assertThat(logged.getString("database.password")).doesNotContain("dbs3cret");
        assertThat(logged.getString("database.hostname")).isEqualTo("db");
        assertThat(task.getMaskedConfigurationMap(props))
                .containsEntry("cockroachdb.changefeed.sink.uri", "kafka://broker:9093?sasl_user=********&sasl_password=********")
                .doesNotContainValue("dbs3cret");
    }
}
