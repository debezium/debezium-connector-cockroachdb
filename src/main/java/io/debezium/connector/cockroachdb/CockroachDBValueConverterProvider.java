/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.Locale;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.CommonConnectorConfig.BinaryHandlingMode;
import io.debezium.data.Json;
import io.debezium.data.vector.DoubleVector;
import io.debezium.relational.Column;
import io.debezium.relational.ValueConverter;
import io.debezium.relational.ValueConverterProvider;
import io.debezium.time.Date;
import io.debezium.time.MicroTime;
import io.debezium.time.MicroTimestamp;
import io.debezium.time.ZonedTime;
import io.debezium.time.ZonedTimestamp;

/**
 * Value converter provider for CockroachDB.
 *
 * <p>Maps CockroachDB column types to Kafka Connect schema types and provides
 * converters that transform changefeed JSON values into the appropriate wire format.
 * Supports standard SQL types, CockroachDB-specific types, and the pgvector-compatible
 * {@code VECTOR} type (CockroachDB 24.2+).</p>
 *
 * <p>CockroachDB changefeeds deliver values as JSON, so all incoming data arrives
 * as strings. The converters parse these strings into the target types.</p>
 *
 * @author Virag Tripathi
 */
public class CockroachDBValueConverterProvider implements ValueConverterProvider {

    private static final Logger LOGGER = LoggerFactory.getLogger(CockroachDBValueConverterProvider.class);

    private final BinaryHandlingMode binaryMode;

    public CockroachDBValueConverterProvider() {
        this(BinaryHandlingMode.BYTES);
    }

    public CockroachDBValueConverterProvider(BinaryHandlingMode binaryMode) {
        this.binaryMode = binaryMode == null ? BinaryHandlingMode.BYTES : binaryMode;
    }

    @Override
    public SchemaBuilder schemaBuilder(Column column) {
        if (column == null) {
            return SchemaBuilder.string().optional();
        }

        String typeName = column.typeName();
        if (typeName == null) {
            return SchemaBuilder.string().optional();
        }

        switch (typeName.toUpperCase(Locale.ROOT)) {
            // Boolean
            case "BOOL":
            case "BOOLEAN":
                return SchemaBuilder.bool().optional();

            // Integer types
            case "INT2":
            case "SMALLINT":
            case "INT16":
                return SchemaBuilder.int16().optional();
            case "INT4":
            case "INT":
            case "INTEGER":
            case "INT32":
                return SchemaBuilder.int32().optional();
            case "INT8":
            case "BIGINT":
            case "INT64":
            case "SERIAL":
                return SchemaBuilder.int64().optional();

            // Floating-point types
            case "FLOAT4":
            case "REAL":
                return SchemaBuilder.float32().optional();
            case "FLOAT8":
            case "DOUBLE PRECISION":
            case "FLOAT":
                return SchemaBuilder.float64().optional();

            // Fixed-precision
            case "NUMERIC":
            case "DECIMAL":
            case "DEC":
                return SchemaBuilder.string().optional();

            // String types
            case "VARCHAR":
            case "CHAR":
            case "CHARACTER VARYING":
            case "TEXT":
            case "STRING":
            case "NAME":
                return SchemaBuilder.string().optional();

            // Binary: the schema type follows binary.handling.mode, matching the other
            // Debezium relational connectors (bytes, or a base64/hex string).
            case "BYTEA":
            case "BYTES":
            case "BLOB":
                return binaryMode.getSchema().optional();

            // Date/time types -- schema names match the Debezium time logical types so downstream
            // consumers (and the JDBC sink) interpret them the same as other Debezium connectors.
            case "DATE":
                return Date.builder().optional();
            case "TIME":
            case "TIME WITHOUT TIME ZONE":
                return MicroTime.builder().optional();
            case "TIMETZ":
            case "TIME WITH TIME ZONE":
                return ZonedTime.builder().optional();
            case "TIMESTAMP":
            case "TIMESTAMP WITHOUT TIME ZONE":
                return MicroTimestamp.builder().optional();
            case "TIMESTAMPTZ":
            case "TIMESTAMP WITH TIME ZONE":
                return ZonedTimestamp.builder().optional();
            case "INTERVAL":
                return SchemaBuilder.string().optional();

            // JSON types. Optional like every other mapping: changefeed events can predate the
            // registered table schema, so a required field fails conversion when the value is absent.
            case "JSON":
            case "JSONB":
                return Json.builder().optional();

            // UUID
            case "UUID":
                return SchemaBuilder.string()
                        .name("io.debezium.data.Uuid")
                        .optional();

            // Network types
            case "INET":
                return SchemaBuilder.string().optional();

            // Array types (CockroachDB supports various array types)
            case "INT2[]":
            case "INT4[]":
            case "INT8[]":
            case "FLOAT4[]":
            case "FLOAT8[]":
            case "TEXT[]":
            case "VARCHAR[]":
            case "BOOL[]":
            case "UUID[]":
            case "STRING[]":
                return SchemaBuilder.string().optional();

            // Enum types
            case "ENUM":
                return SchemaBuilder.string().optional();

            // Bit types
            case "BIT":
            case "VARBIT":
            case "BIT VARYING":
                return SchemaBuilder.string().optional();

            // pgvector-compatible VECTOR type (CockroachDB 24.2+). Optional for the same reason
            // as JSON/JSONB above.
            case "VECTOR":
                return DoubleVector.builder().optional();

            // Geography/Geometry (CockroachDB spatial types)
            case "GEOGRAPHY":
            case "GEOMETRY":
                return SchemaBuilder.string().optional();

            default:
                if (typeName.toUpperCase(Locale.ROOT).endsWith("[]")) {
                    return SchemaBuilder.string().optional();
                }
                LOGGER.debug("Unknown CockroachDB type '{}', mapping to optional string", typeName);
                return SchemaBuilder.string().optional();
        }
    }

    /**
     * The converter of a column. A column that bounds the chunks of an incremental snapshot comes as a
     * {@link SnapshotKeyValue}, and the record gets the value that a changefeed event would carry.
     */
    @Override
    public ValueConverter converter(Column column, Field fieldDefn) {
        final ValueConverter converter = converterOfType(column, fieldDefn);
        return value -> converter.convert(value instanceof SnapshotKeyValue ? ((SnapshotKeyValue) value).changefeedValue() : value);
    }

    private ValueConverter converterOfType(Column column, Field fieldDefn) {
        if (column == null || fieldDefn == null) {
            return value -> value != null ? value.toString() : null;
        }

        String typeName = column.typeName();
        if (typeName == null) {
            return value -> value != null ? value.toString() : null;
        }

        switch (typeName.toUpperCase(Locale.ROOT)) {
            case "BOOL":
            case "BOOLEAN":
                return value -> {
                    if (value == null) {
                        return null;
                    }
                    if (value instanceof Boolean) {
                        return value;
                    }
                    String s = value.toString().trim().toLowerCase(Locale.ROOT);
                    return "true".equals(s) || "t".equals(s) || "1".equals(s) || "yes".equals(s);
                };

            case "INT2":
            case "SMALLINT":
            case "INT16":
                return value -> value == null ? null : Short.parseShort(value.toString().trim());

            case "INT4":
            case "INT":
            case "INTEGER":
            case "INT32":
                return value -> value == null ? null : Integer.parseInt(value.toString().trim());

            case "INT8":
            case "BIGINT":
            case "INT64":
            case "SERIAL":
                return value -> value == null ? null : Long.parseLong(value.toString().trim());

            case "FLOAT4":
            case "REAL":
                return value -> value == null ? null : Float.parseFloat(value.toString().trim());

            case "FLOAT8":
            case "DOUBLE PRECISION":
            case "FLOAT":
                return value -> value == null ? null : Double.parseDouble(value.toString().trim());

            // pgvector-compatible VECTOR type (CockroachDB 24.2+)
            case "VECTOR":
                return value -> {
                    if (value == null) {
                        return null;
                    }
                    Schema schema = fieldDefn.schema();
                    return DoubleVector.fromLogical(schema, value.toString());
                };

            // TIMESTAMP without time zone -> MicroTimestamp (micros since epoch, interpreted as UTC).
            case "TIMESTAMP":
            case "TIMESTAMP WITHOUT TIME ZONE":
                return value -> {
                    if (value == null || value instanceof Long) {
                        return value;
                    }
                    return CockroachDBTemporalConversions.parseTimestampMicros(value.toString());
                };

            // TIMESTAMPTZ -> ZonedTimestamp (offset-qualified ISO-8601 string).
            case "TIMESTAMPTZ":
            case "TIMESTAMP WITH TIME ZONE":
                return value -> value == null ? null : CockroachDBTemporalConversions.normalizeZonedTimestamp(value.toString());

            // TIME without time zone -> MicroTime (micros since midnight).
            case "TIME":
            case "TIME WITHOUT TIME ZONE":
                return value -> {
                    if (value == null || value instanceof Long) {
                        return value;
                    }
                    return CockroachDBTemporalConversions.parseTimeMicros(value.toString());
                };

            // TIMETZ -> ZonedTime (offset-qualified ISO-8601 string).
            case "TIMETZ":
            case "TIME WITH TIME ZONE":
                return value -> value == null ? null : CockroachDBTemporalConversions.normalizeZonedTime(value.toString());

            case "DATE":
                return value -> {
                    if (value == null) {
                        return null;
                    }
                    if (value instanceof Integer) {
                        return value;
                    }
                    try {
                        return (int) LocalDate.parse(value.toString().trim()).toEpochDay();
                    }
                    catch (DateTimeParseException e) {
                        return null;
                    }
                };

            // Binary types: accept decoded bytes from the emitter or the raw changefeed hex
            // literal, and emit per binary.handling.mode.
            case "BYTEA":
            case "BYTES":
            case "BLOB":
                return value -> {
                    if (value == null) {
                        return null;
                    }
                    byte[] bytes;
                    if (value instanceof byte[]) {
                        bytes = (byte[]) value;
                    }
                    else if (value instanceof ByteBuffer) {
                        bytes = ((ByteBuffer) value).array();
                    }
                    else {
                        bytes = decodeBytesLiteral(value.toString());
                        if (bytes == null) {
                            return null;
                        }
                    }
                    return encodeBinary(bytes);
                };

            // JSON types -- pass through as string
            case "JSON":
            case "JSONB":
                return value -> value != null ? value.toString() : null;

            default:
                return value -> value != null ? value.toString() : null;
        }
    }

    /**
     * Returns binary data in the form in which the connector emits it, which
     * {@code binary.handling.mode} decides: bytes, or a base64 or hex string.
     */
    Object encodeBinary(byte[] bytes) {
        switch (binaryMode) {
            case BASE64:
                return Base64.getEncoder().encodeToString(bytes);
            case BASE64_URL_SAFE:
                return Base64.getUrlEncoder().encodeToString(bytes);
            case HEX:
                return toHex(bytes);
            case BYTES:
            default:
                return ByteBuffer.wrap(bytes);
        }
    }

    /**
     * Decodes the bytea literal that CockroachDB changefeeds use for BYTES values
     * ({@code \x} followed by hex digits). Returns null for values that do not parse,
     * after logging them, so a malformed value degrades to a null field instead of
     * failing the event.
     */
    public static byte[] decodeBytesLiteral(String text) {
        if (text == null) {
            return null;
        }
        if (text.startsWith("\\x") || text.startsWith("\\X")) {
            String hex = text.substring(2);
            if (hex.length() % 2 != 0) {
                LOGGER.warn("Cannot decode bytes literal with odd hex length: {} characters", hex.length());
                return null;
            }
            byte[] bytes = new byte[hex.length() / 2];
            try {
                for (int i = 0; i < bytes.length; i++) {
                    bytes[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
                }
            }
            catch (NumberFormatException e) {
                LOGGER.warn("Cannot decode bytes literal: {}", e.getMessage());
                return null;
            }
            return bytes;
        }
        try {
            // Fallback for base64-encoded payloads produced by non-enriched encoders.
            return Base64.getDecoder().decode(text);
        }
        catch (IllegalArgumentException e) {
            LOGGER.warn("Cannot decode bytes value as hex literal or base64: {}", e.getMessage());
            return null;
        }
    }

    private static String toHex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }
}
