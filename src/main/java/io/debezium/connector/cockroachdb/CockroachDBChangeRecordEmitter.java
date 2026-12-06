/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Locale;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.debezium.connector.cockroachdb.serialization.ChangefeedJsonMapper;
import io.debezium.data.Envelope;
import io.debezium.relational.Column;
import io.debezium.relational.RelationalChangeRecordEmitter;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.Table;
import io.debezium.util.Clock;

/**
 * Emits change records for CockroachDB changefeed events by extracting
 * column values from the enriched envelope JSON and aligning them to the
 * table schema discovered from {@code information_schema}.
 *
 * @author Virag Tripathi
 */
public class CockroachDBChangeRecordEmitter extends RelationalChangeRecordEmitter<CockroachDBPartition> {

    private static final Logger LOGGER = LoggerFactory.getLogger(CockroachDBChangeRecordEmitter.class);

    private final Table table;
    private final JsonNode afterNode;
    private final JsonNode beforeNode;
    private final JsonNode keyNode;
    private final Envelope.Operation operation;

    public CockroachDBChangeRecordEmitter(CockroachDBPartition partition,
                                          CockroachDBOffsetContext offsetContext,
                                          Clock clock,
                                          RelationalDatabaseConnectorConfig connectorConfig,
                                          Table table,
                                          Envelope.Operation operation,
                                          JsonNode afterNode,
                                          JsonNode beforeNode) {
        this(partition, offsetContext, clock, connectorConfig, table, operation, afterNode, beforeNode, null);
    }

    public CockroachDBChangeRecordEmitter(CockroachDBPartition partition,
                                          CockroachDBOffsetContext offsetContext,
                                          Clock clock,
                                          RelationalDatabaseConnectorConfig connectorConfig,
                                          Table table,
                                          Envelope.Operation operation,
                                          JsonNode afterNode,
                                          JsonNode beforeNode,
                                          JsonNode keyNode) {
        super(partition, offsetContext, clock, connectorConfig);
        this.table = table;
        this.operation = operation;
        this.afterNode = afterNode;
        this.beforeNode = beforeNode;
        this.keyNode = keyNode;
    }

    @Override
    public Envelope.Operation getOperation() {
        return operation;
    }

    @Override
    protected Object[] getOldColumnValues() {
        if (beforeNode == null || beforeNode.isNull() || beforeNode.isMissingNode()) {
            return keyColumnValues();
        }
        return extractColumnValues(beforeNode);
    }

    /**
     * Changefeeds created without the {@code diff} option omit the before image, but the
     * changefeed message key always carries the primary key columns. The record key for delete
     * events is built from the old column values, so without this fallback deletes would emit a
     * null key against the required key schema and fail key conversion.
     */
    private Object[] keyColumnValues() {
        if (keyNode == null || keyNode.isNull() || keyNode.isMissingNode()) {
            return null;
        }
        List<Column> columns = table.columns();
        List<String> primaryKeyColumns = table.primaryKeyColumnNames();
        Object[] values = new Object[columns.size()];
        boolean found = false;
        for (int i = 0; i < columns.size(); i++) {
            Column column = columns.get(i);
            if (!primaryKeyColumns.contains(column.name())) {
                continue;
            }
            JsonNode keyValue = null;
            if (keyNode.isObject() && keyNode.has(column.name())) {
                // The key of the enriched envelope: an object keyed by column name.
                keyValue = keyNode.get(column.name());
            }
            else if (keyNode.isArray() && keyNode.size() == primaryKeyColumns.size()) {
                // The key of the wrapped envelope: an array in the order of the primary index. An array of
                // another length has a column that the record key does not have (see keyByColumnName), and
                // read by position its values would go to the wrong columns.
                keyValue = keyNode.get(primaryKeyColumns.indexOf(column.name()));
            }
            if (keyValue != null && !keyValue.isNull()) {
                values[i] = convertJsonValue(keyValue, column);
                found = true;
            }
        }
        return found ? values : null;
    }

    /**
     * Returns a message key that is an array as an object of its columns. The key of the enriched envelope,
     * which the connector asks for, is an object of the key columns. The key of the wrapped envelope is an
     * array of their values in the order of the primary index, and that index can have a column that the
     * table of the connector does not have: the shard column of a hash-sharded primary key.
     *
     * @param key the message key
     * @param keyColumns the names of the columns of the primary index, in its order
     * @return the key by column name, or the key itself when it is no array of as many values
     */
    public static JsonNode keyByColumnName(JsonNode key, List<String> keyColumns) {
        if (key == null || !key.isArray() || key.size() != keyColumns.size()) {
            return key;
        }
        final ObjectNode named = JsonNodeFactory.instance.objectNode();
        for (int i = 0; i < keyColumns.size(); i++) {
            named.set(keyColumns.get(i), key.get(i));
        }
        return named;
    }

    @Override
    protected Object[] getNewColumnValues() {
        if (afterNode == null || afterNode.isNull() || afterNode.isMissingNode()) {
            return null;
        }
        return extractColumnValues(afterNode);
    }

    private Object[] extractColumnValues(JsonNode dataNode) {
        final Object[] values = extractColumnValues(dataNode, table.columns());
        completeFromMessageKey(values);
        return values;
    }

    /**
     * A row image does not carry a virtual computed column, and the changefeed message key carries every
     * column of the primary key. A primary key column without a value in the row image gets its value from the
     * message key, so every event of a row has the same record key.
     */
    private void completeFromMessageKey(Object[] values) {
        if (keyNode == null || !keyNode.isObject()) {
            return;
        }
        for (String name : table.primaryKeyColumnNames()) {
            Column column = table.columnWithName(name);
            if (column == null) {
                continue;
            }
            // The values are in the order of the columns, and a position starts at 1.
            int index = column.position() - 1;
            if (index >= values.length || values[index] != null) {
                continue;
            }
            JsonNode keyValue = keyNode.get(column.name());
            if (keyValue != null && !keyValue.isNull()) {
                values[index] = convertJsonValue(keyValue, column);
            }
        }
    }

    /**
     * Extracts values from a JSON node in the order of the supplied columns.
     * Each value is converted to a Java type appropriate for the column's JDBC type.
     *
     * @param dataNode the JSON object containing field values; must not be null
     * @param columns  the ordered list of columns to extract; must not be null
     * @return an array of converted values in column order
     */
    public static Object[] extractColumnValues(JsonNode dataNode, List<Column> columns) {
        Object[] values = new Object[columns.size()];

        for (int i = 0; i < columns.size(); i++) {
            Column column = columns.get(i);
            JsonNode fieldNode = dataNode.get(column.name());

            if (fieldNode == null || fieldNode.isNull()) {
                values[i] = null;
            }
            else {
                values[i] = convertJsonValue(fieldNode, column);
            }
        }
        return values;
    }

    /**
     * Converts a JSON value to the appropriate Java type based on the column's data type.
     * Changefeed JSON uses standard JSON types; this maps them to Java types that
     * the {@code CockroachDBValueConverterProvider} and Kafka Connect expect.
     */
    private static Object convertJsonValue(JsonNode node, Column column) {
        if (node.isNull()) {
            return null;
        }

        String typeName = column.typeName();
        if (typeName == null) {
            return node.asText();
        }

        switch (typeName.toUpperCase(Locale.ROOT)) {
            case "BOOL":
            case "BOOLEAN":
                return node.asBoolean();
            case "INT2":
            case "SMALLINT":
                return (short) node.asInt();
            case "INT4":
            case "INT":
            case "INTEGER":
                return node.asInt();
            case "INT8":
            case "BIGINT":
            case "SERIAL":
                return node.asLong();
            case "FLOAT4":
            case "REAL":
                return (float) node.asDouble();
            case "FLOAT8":
            case "DOUBLE PRECISION":
                return node.asDouble();
            case "NUMERIC":
            case "DECIMAL":
            case "DEC":
                // Emit the exact source digits; toPlainString avoids scientific notation.
                return node.isNumber() ? node.decimalValue().toPlainString() : node.asText();
            case "BYTEA":
            case "BYTES":
            case "BLOB":
                // Changefeeds encode bytes as the bytea hex literal ("\x01ff"); decode so the
                // value satisfies the Connect BYTES schema instead of failing validation.
                return CockroachDBValueConverterProvider.decodeBytesLiteral(node.asText());
            case "TIMESTAMP":
            case "TIMESTAMP WITHOUT TIME ZONE":
                return CockroachDBTemporalConversions.parseTimestampMicros(node.asText());
            case "TIMESTAMPTZ":
            case "TIMESTAMP WITH TIME ZONE":
                // ZonedTimestamp is an offset-qualified string; normalize so it satisfies the type.
                return CockroachDBTemporalConversions.normalizeZonedTimestamp(node.asText());
            case "TIME":
            case "TIME WITHOUT TIME ZONE":
                return CockroachDBTemporalConversions.parseTimeMicros(node.asText());
            case "TIMETZ":
            case "TIME WITH TIME ZONE":
                // ZonedTime is an offset-qualified string; normalize so it satisfies the type.
                return CockroachDBTemporalConversions.normalizeZonedTime(node.asText());
            case "DATE":
                return parseDateDays(node.asText());
            case "JSON":
            case "JSONB":
                // The event carries a JSONB value as JSON, and the field holds the JSON text of the
                // value. For a JSONB string that is the string with its quotes and escapes: without
                // them the text is no JSON, or it is the JSON of another value.
                return ChangefeedJsonMapper.toJsonText(node);
            default:
                // STRING, TEXT, VARCHAR, UUID, INET, INTERVAL,
                // ENUM, arrays, GEOGRAPHY, GEOMETRY, VECTOR
                if (node.isTextual()) {
                    return node.asText();
                }
                else if (node.isNumber()) {
                    return node.numberValue();
                }
                else if (node.isBoolean()) {
                    return node.asBoolean();
                }
                else {
                    // Objects, arrays -> JSON string representation
                    return ChangefeedJsonMapper.toJsonText(node);
                }
        }
    }

    /**
     * Parses a CockroachDB date string into days since epoch.
     * Debezium's {@code Date} schema expects {@code int} (days since 1970-01-01).
     */
    private static Integer parseDateDays(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        try {
            LocalDate date = LocalDate.parse(value);
            return (int) date.toEpochDay();
        }
        catch (DateTimeParseException e) {
            LOGGER.warn("Cannot parse date '{}', returning null", value);
            return null;
        }
    }
}
