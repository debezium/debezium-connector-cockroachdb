/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb.integration;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.common.metrics.PluginMetrics;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Tables whose names have characters that Kafka does not accept in a topic name, or a part that looks like
 * the escape that CockroachDB uses for such a character (debezium/dbz#3247). CockroachDB escapes the
 * name of the changefeed topic, and the connector has to read from the topic with that name.
 *
 * @author Virag Tripathi
 */
public class CockroachDBTopicNamesIT extends AbstractCockroachDBPipelineIT {

    private static final String SCENARIO = "topic-names-test";
    private static final String DATABASE = "topic_names_testdb";

    /** The name of every table, and the changefeed topic that CockroachDB creates for it. */
    private static final Map<String, String> TOPICS = new LinkedHashMap<>();

    static {
        final String topicsOfTheDatabase = SCENARIO + "." + DATABASE + ".public.";
        TOPICS.put("t_plain", topicsOfTheDatabase + "t_plain");
        TOPICS.put("t$dollar", topicsOfTheDatabase + "t_u0024_dollar");
        TOPICS.put("Order Items", topicsOfTheDatabase + "Order_u0020_Items");
        TOPICS.put("caf\u00e9", topicsOfTheDatabase + "caf_u00e9_");
        // Kafka accepts a dot.
        TOPICS.put("dotted.name", topicsOfTheDatabase + "dotted.name");
        // "_u2024_" looks like an escape, so every character of it is escaped.
        TOPICS.put("events_u2024_archive", topicsOfTheDatabase + "events_u005f__u0075__u0032__u0030__u0032__u0034__u005f_archive");
        // "_u00_" looks like an escape, and what follows it starts with "u", not with "_u".
        TOPICS.put("x_u00_u0021_y", topicsOfTheDatabase + "x_u005f__u0075__u0030__u0030__u005f_u0021_y");
        // A topic name of more than 249 characters, the longest that Kafka accepts, is cut to that length.
        final String longName = "long_" + "x".repeat(225);
        TOPICS.put(longName, (topicsOfTheDatabase + longName).substring(0, 249));
    }

    private Connection connection;

    /** The offsets that Kafka Connect would hold for the connector, once a record has delivered them. */
    private Map<String, Object> storedOffsets;

    @AfterEach
    public void closeConnection() throws Exception {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
        connection = null;
    }

    @Test
    public void shouldCaptureTablesWhoseNamesKafkaDoesNotAcceptInATopicName() throws Exception {
        connection = openDatabase(DATABASE);
        for (String table : TOPICS.keySet()) {
            sql("CREATE TABLE " + quoted(table) + " (id INT8 PRIMARY KEY, v STRING)");
            sql("INSERT INTO " + quoted(table) + " VALUES (1, 'seed')");
        }

        final Map<String, String> config = baseConnectorConfig(SCENARIO, DATABASE, "public\\..*");
        startTask(config);

        final Map<String, Set<String>> rows = new HashMap<>();
        collect(rows, () -> everyTableHas(rows, "1 seed"), 60);
        assertThat(tablesWith(rows, "1 seed")).as("The initial scan delivers the row of every table").isEqualTo(TOPICS.keySet());

        for (String table : TOPICS.keySet()) {
            sql("INSERT INTO " + quoted(table) + " VALUES (2, 'live')");
            sql("UPDATE " + quoted(table) + " SET v = 'changed' WHERE id = 1");
            sql("DELETE FROM " + quoted(table) + " WHERE id = 2");
        }
        collect(rows, () -> everyTableHas(rows, "1 changed") && everyTableHas(rows, "deleted 2"), 60);
        assertThat(tablesWith(rows, "1 changed")).as("The update of every table arrives").isEqualTo(TOPICS.keySet());
        assertThat(tablesWith(rows, "deleted 2")).as("The delete of every table arrives").isEqualTo(TOPICS.keySet());

        assertThat(changefeedTopics())
                .as("The topics that CockroachDB created are the ones that the connector reads, and there is no other")
                .containsExactlyInAnyOrderElementsOf(TOPICS.values());

        // A restart with the offsets: the connector finds its changefeed and its positions in the topics again.
        stopTask();
        assertThat(storedOffsets).as("A record has delivered the offsets").isNotNull();
        startTask(config);
        for (String table : TOPICS.keySet()) {
            sql("INSERT INTO " + quoted(table) + " VALUES (3, 'after restart')");
        }
        final Map<String, Set<String>> rowsAfterRestart = new HashMap<>();
        collect(rowsAfterRestart, () -> everyTableHas(rowsAfterRestart, "3 after restart"), 60);
        assertThat(tablesWith(rowsAfterRestart, "3 after restart")).as("The row that was inserted after the restart arrives")
                .isEqualTo(TOPICS.keySet());
        assertThat(tablesWith(rowsAfterRestart, "1 seed")).as("The connector resumes and does not read the topics again").isEmpty();
        assertThat(runningChangefeeds()).as("The connector uses the changefeed that it created before").isEqualTo(1);
        assertThat(changefeedTopics()).containsExactlyInAnyOrderElementsOf(TOPICS.values());
    }

    /**
     * Polls for the given number of seconds or until the condition holds, and adds what arrives to the rows of
     * its table: the id and the value of a row image, or that the row was deleted.
     */
    private void collect(Map<String, Set<String>> rows, BooleanSupplier done, int seconds) throws Exception {
        for (int i = 0; i < seconds && !done.getAsBoolean(); i++) {
            for (SourceRecord record : pollForRecords(1, 1)) {
                if (record.sourceOffset() != null) {
                    storedOffsets = new HashMap<>(record.sourceOffset());
                }
                if (!(record.value() instanceof Struct)) {
                    continue;
                }
                final Struct value = (Struct) record.value();
                final Struct after = value.getStruct("after");
                final String row = after != null
                        ? after.getInt64("id") + " " + after.getString("v")
                        : "deleted " + ((Struct) record.key()).getInt64("id");
                rows.computeIfAbsent(value.getStruct("source").getString("table"), table -> new TreeSet<>()).add(row);
            }
        }
    }

    private static boolean everyTableHas(Map<String, Set<String>> rows, String row) {
        return tablesWith(rows, row).containsAll(TOPICS.keySet());
    }

    private static Set<String> tablesWith(Map<String, Set<String>> rows, String row) {
        return rows.entrySet().stream()
                .filter(entry -> entry.getValue().contains(row))
                .map(Map.Entry::getKey)
                .collect(Collectors.toSet());
    }

    /** The topics in Kafka that begin with the topic prefix of the connector and the database. */
    private Set<String> changefeedTopics() throws Exception {
        final Map<String, Object> adminConfig = new HashMap<>();
        adminConfig.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers().replaceFirst("^PLAINTEXT://", ""));
        try (Admin admin = Admin.create(adminConfig)) {
            return admin.listTopics().names().get().stream()
                    .filter(topic -> topic.startsWith(SCENARIO + "." + DATABASE + "."))
                    .collect(Collectors.toCollection(TreeSet::new));
        }
    }

    private int runningChangefeeds() throws Exception {
        try (Statement stmt = connection.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT count(*) FROM [SHOW CHANGEFEED JOBS] WHERE status = 'running' "
                        + "AND description LIKE '%topic_prefix=" + SCENARIO + ".%'")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private void sql(String statement) throws Exception {
        try (Statement stmt = connection.createStatement()) {
            stmt.execute(statement);
        }
    }

    private static String quoted(String name) {
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }

    @Override
    protected SourceTaskContext createMockContext() {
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
                        return storedOffsets;
                    }

                    @Override
                    public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
                        final Map<Map<String, T>, Map<String, Object>> offsets = new HashMap<>();
                        if (storedOffsets != null) {
                            for (Map<String, T> partition : partitions) {
                                offsets.put(partition, storedOffsets);
                            }
                        }
                        return offsets;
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
