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
                // Kafka changefeed key with schema enrichment: an object keyed by column name.
                keyValue = keyNode.get(column.name());
            }
            else if (keyNode.isArray()) {
                // Sinkless and plain JSON changefeed keys: an array in primary key column order.
                int position = primaryKeyColumns.indexOf(column.name());
                if (position >= 0 && position < keyNode.size()) {
                    keyValue = keyNode.get(position);
                }
            }
            if (keyValue != null && !keyValue.isNull()) {
                values[i] = convertJsonValue(keyValue, column);
                found = true;
            }
        }
        return found ? values : null;
    }

    @Override
    protected Object[] getNewColumnValues() {
        if (afterNode == null || afterNode.isNull() || afterNode.isMissingNode()) {
            return null;
        }
        return extractColumnValues(afterNode);
    }

    private Object[] extractColumnValues(JsonNode dataNode) {
        return extractColumnValues(dataNode, table.columns());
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
