/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.sql.Types;
import java.time.LocalDate;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.CommonConnectorConfig.BinaryHandlingMode;
import io.debezium.config.Configuration;
import io.debezium.data.vector.DoubleVector;
import io.debezium.relational.Column;
import io.debezium.relational.CustomConverterRegistry;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchema;
import io.debezium.relational.TableSchemaBuilder;
import io.debezium.relational.ValueConverter;
import io.debezium.spi.topic.TopicNamingStrategy;

/**
 * Unit tests for {@link CockroachDBValueConverterProvider} verifying schema mapping
 * and value conversion for CockroachDB types, including pgvector-compatible
 * vector types.
 *
 * <p>Also carries the required-field regression tests (debezium/dbz#2253): changefeed events
 * can predate the registered table schema, so every value field the provider produces must be
 * optional regardless of column nullability, or {@code JsonConverter} fails with "Conversion
 * error: null value for field that is required and has no default value".</p>
 *
 * @author Virag Tripathi
 */
public class CockroachDBValueConverterProviderTest {

    private CockroachDBValueConverterProvider provider;

    @BeforeEach
    void setUp() {
        provider = new CockroachDBValueConverterProvider();
    }

    // --- Schema builder tests ---

    @Test
    void booleanColumnReturnsOptionalBool() {
        Column col = column("BOOL");
        SchemaBuilder builder = provider.schemaBuilder(col);
        assertThat(builder.build().type()).isEqualTo(Schema.Type.BOOLEAN);
        assertThat(builder.build().isOptional()).isTrue();
    }

    @Test
    void int8ColumnReturnsOptionalInt64() {
        Column col = column("INT8");
        SchemaBuilder builder = provider.schemaBuilder(col);
        assertThat(builder.build().type()).isEqualTo(Schema.Type.INT64);
    }

    @Test
    void float8ColumnReturnsOptionalFloat64() {
        Column col = column("FLOAT8");
        SchemaBuilder builder = provider.schemaBuilder(col);
        assertThat(builder.build().type()).isEqualTo(Schema.Type.FLOAT64);
    }

    @Test
    void jsonbColumnReturnsJsonSchema() {
        Column col = column("JSONB");
        SchemaBuilder builder = provider.schemaBuilder(col);
        assertThat(builder.build().name()).isEqualTo("io.debezium.data.Json");
    }

    @Test
    void uuidColumnReturnsUuidSchema() {
        Column col = column("UUID");
        SchemaBuilder builder = provider.schemaBuilder(col);
        assertThat(builder.build().name()).isEqualTo("io.debezium.data.Uuid");
    }

    @Test
    void vectorColumnReturnsDoubleVectorSchema() {
        Column col = column("VECTOR");
        SchemaBuilder builder = provider.schemaBuilder(col);
        Schema schema = builder.build();
        assertThat(schema.name()).isEqualTo(DoubleVector.LOGICAL_NAME);
        assertThat(schema.type()).isEqualTo(Schema.Type.ARRAY);
    }

    @Test
    void jsonColumnSchemaIsOptional() {
        assertThat(provider.schemaBuilder(column("JSON")).build().isOptional()).isTrue();
    }

    @Test
    void jsonbColumnSchemaIsOptional() {
        assertThat(provider.schemaBuilder(column("JSONB")).build().isOptional()).isTrue();
    }

    @Test
    void vectorColumnSchemaIsOptional() {
        assertThat(provider.schemaBuilder(column("VECTOR")).build().isOptional()).isTrue();
    }

    @Test
    void everyMappedTypeReturnsAnOptionalSchema() {
        // Changefeed events can predate the registered table schema, so every field must be
        // optional regardless of column nullability. A required field with no default fails
        // JsonConverter when the value is absent.
        List<String> typeNames = List.of(
                "BOOL", "BOOLEAN", "INT2", "SMALLINT", "INT16", "INT4", "INT", "INTEGER", "INT32",
                "INT8", "BIGINT", "INT64", "SERIAL", "FLOAT4", "REAL", "FLOAT8", "DOUBLE PRECISION",
                "FLOAT", "NUMERIC", "DECIMAL", "DEC", "VARCHAR", "CHAR", "CHARACTER VARYING", "TEXT",
                "STRING", "NAME", "BYTEA", "BYTES", "BLOB", "DATE", "TIME", "TIME WITHOUT TIME ZONE",
                "TIMETZ", "TIME WITH TIME ZONE", "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE",
                "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE", "INTERVAL", "JSON", "JSONB", "UUID",
                "INET", "ENUM", "BIT", "VARBIT", "BIT VARYING", "VECTOR", "GEOGRAPHY", "GEOMETRY");
        for (String typeName : typeNames) {
            assertThat(provider.schemaBuilder(column(typeName)).build().isOptional())
                    .as("schema for %s must be optional", typeName)
                    .isTrue();
        }
    }

    @Test
    void unknownTypeReturnsOptionalString() {
        Column col = column("SOMEFUTURETYPE");
        SchemaBuilder builder = provider.schemaBuilder(col);
        assertThat(builder.build().type()).isEqualTo(Schema.Type.STRING);
        assertThat(builder.build().isOptional()).isTrue();
    }

    @Test
    void nullColumnReturnsOptionalString() {
        SchemaBuilder builder = provider.schemaBuilder(null);
        assertThat(builder.build().type()).isEqualTo(Schema.Type.STRING);
    }

    @Test
    void nullTypeNameReturnsOptionalString() {
        Column col = Column.editor().name("col").type("unknown").create();
        SchemaBuilder builder = provider.schemaBuilder(col);
        assertThat(builder.build().type()).isEqualTo(Schema.Type.STRING);
    }

    @Test
    void temporalColumnsReturnDebeziumLogicalSchemas() {
        // Schema names must match the Debezium time logical types (parity with other connectors).
        assertThat(provider.schemaBuilder(column("TIMESTAMP")).build().name())
                .isEqualTo("io.debezium.time.MicroTimestamp");
        assertThat(provider.schemaBuilder(column("TIMESTAMPTZ")).build().name())
                .isEqualTo("io.debezium.time.ZonedTimestamp");
        assertThat(provider.schemaBuilder(column("TIME")).build().name())
                .isEqualTo("io.debezium.time.MicroTime");
        assertThat(provider.schemaBuilder(column("TIMETZ")).build().name())
                .isEqualTo("io.debezium.time.ZonedTime");
        assertThat(provider.schemaBuilder(column("DATE")).build().name())
                .isEqualTo("io.debezium.time.Date");
        // TIMESTAMPTZ/TIMETZ are strings; TIMESTAMP/TIME are int64.
        assertThat(provider.schemaBuilder(column("TIMESTAMPTZ")).build().type()).isEqualTo(Schema.Type.STRING);
        assertThat(provider.schemaBuilder(column("TIMETZ")).build().type()).isEqualTo(Schema.Type.STRING);
        assertThat(provider.schemaBuilder(column("TIMESTAMP")).build().type()).isEqualTo(Schema.Type.INT64);
        assertThat(provider.schemaBuilder(column("TIME")).build().type()).isEqualTo(Schema.Type.INT64);
    }

    @Test
    void bytesColumnReturnsBytesSchema() {
        Column col = column("BYTEA");
        SchemaBuilder builder = provider.schemaBuilder(col);
        assertThat(builder.build().type()).isEqualTo(Schema.Type.BYTES);
    }

    @Test
    void arrayTypeFallsBackToString() {
        Column col = column("TEXT[]");
        SchemaBuilder builder = provider.schemaBuilder(col);
        assertThat(builder.build().type()).isEqualTo(Schema.Type.STRING);
    }

    // --- Value converter tests ---

    @Test
    void booleanConverterHandlesTrueValues() {
        Column col = column("BOOL");
        Schema schema = provider.schemaBuilder(col).build();
        Field field = new Field("test", 0, schema);
        ValueConverter converter = provider.converter(col, field);

        assertThat(converter.convert("true")).isEqualTo(true);
        assertThat(converter.convert("t")).isEqualTo(true);
        assertThat(converter.convert("1")).isEqualTo(true);
        assertThat(converter.convert("yes")).isEqualTo(true);
        assertThat(converter.convert("false")).isEqualTo(false);
        assertThat(converter.convert(null)).isNull();
    }

    @Test
    void int64ConverterParsesStrings() {
        Column col = column("INT8");
        Schema schema = provider.schemaBuilder(col).build();
        Field field = new Field("test", 0, schema);
        ValueConverter converter = provider.converter(col, field);

        assertThat(converter.convert("12345")).isEqualTo(12345L);
        assertThat(converter.convert(null)).isNull();
    }

    @Test
    void float64ConverterParsesStrings() {
        Column col = column("FLOAT8");
        Schema schema = provider.schemaBuilder(col).build();
        Field field = new Field("test", 0, schema);
        ValueConverter converter = provider.converter(col, field);

        assertThat(converter.convert("3.14")).isEqualTo(3.14);
        assertThat(converter.convert(null)).isNull();
    }

    @Test
    void timestampConverterHandlesZonedAndZonelessStrings() {
        Column col = column("TIMESTAMP");
        Schema schema = provider.schemaBuilder(col).build();
        Field field = new Field("ts", 0, schema);
        ValueConverter converter = provider.converter(col, field);

        // Already-parsed micros pass through unchanged.
        assertThat(converter.convert(1_000_000L)).isEqualTo(1_000_000L);
        // TIMESTAMP without time zone (the previously-failing case) is interpreted as UTC.
        assertThat(converter.convert("1970-01-01T00:00:01.000")).isEqualTo(1_000_000L);
        assertThat(converter.convert("2026-06-08T11:01:45.883")).isNotNull();
        // TIMESTAMPTZ with a trailing Z still works.
        assertThat(converter.convert("1970-01-01T00:00:01Z")).isEqualTo(1_000_000L);
        assertThat(converter.convert(null)).isNull();
        assertThat(converter.convert("not-a-timestamp")).isNull();
    }

    @Test
    void timeConverterParsesToMicrosSinceMidnight() {
        Column col = column("TIME");
        Field field = new Field("tm", 0, provider.schemaBuilder(col).build());
        ValueConverter converter = provider.converter(col, field);

        assertThat(converter.convert("00:00:01")).isEqualTo(1_000_000L);
        assertThat(converter.convert("00:00:00.000001")).isEqualTo(1L);
        assertThat(converter.convert("11:01:45.883")).isNotNull();
        assertThat(converter.convert(1_000_000L)).isEqualTo(1_000_000L);
        assertThat(converter.convert(null)).isNull();
        assertThat(converter.convert("not-a-time")).isNull();
    }

    @Test
    void zonedTimestampAndZonedTimeConvertersNormalizeOffsets() {
        Column tstz = column("TIMESTAMPTZ");
        ValueConverter tstzConv = provider.converter(tstz, new Field("tstz", 0, provider.schemaBuilder(tstz).build()));
        // A Z value already satisfies ISO_OFFSET_DATE_TIME and is kept.
        assertThat(tstzConv.convert("2026-06-08T09:01:45.883Z")).isEqualTo("2026-06-08T09:01:45.883Z");
        // A zoneless value (old row replayed under a TZ schema) is interpreted as UTC.
        assertThat(tstzConv.convert("2026-06-08T09:01:45.883")).isEqualTo("2026-06-08T09:01:45.883Z");
        assertThat(tstzConv.convert(null)).isNull();

        Column tmtz = column("TIMETZ");
        ValueConverter tmtzConv = provider.converter(tmtz, new Field("tmtz", 0, provider.schemaBuilder(tmtz).build()));
        // CockroachDB emits a short "+02" offset; ZonedTime requires "+02:00" downstream.
        assertThat(tmtzConv.convert("11:01:45.883+02")).isEqualTo("11:01:45.883+02:00");
        assertThat(tmtzConv.convert(null)).isNull();
    }

    @Test
    @SuppressWarnings("unchecked")
    void vectorConverterParsesVectorString() {
        Column col = column("VECTOR");
        Schema schema = provider.schemaBuilder(col).build();
        Field field = new Field("embedding", 0, schema);
        ValueConverter converter = provider.converter(col, field);

        Object result = converter.convert("[1.0,2.5,3.7]");
        assertThat(result).isInstanceOf(List.class);
        List<Double> vector = (List<Double>) result;
        assertThat(vector).hasSize(3);
        assertThat(vector.get(0)).isEqualTo(1.0);
        assertThat(vector.get(1)).isEqualTo(2.5);
        assertThat(vector.get(2)).isEqualTo(3.7);
    }

    @Test
    void vectorConverterHandlesNull() {
        Column col = column("VECTOR");
        Schema schema = provider.schemaBuilder(col).build();
        Field field = new Field("embedding", 0, schema);
        ValueConverter converter = provider.converter(col, field);

        assertThat(converter.convert(null)).isNull();
    }

    @Test
    void jsonbConverterPassesThrough() {
        Column col = column("JSONB");
        Schema schema = provider.schemaBuilder(col).build();
        Field field = new Field("data", 0, schema);
        ValueConverter converter = provider.converter(col, field);

        assertThat(converter.convert("{\"key\":\"value\"}")).isEqualTo("{\"key\":\"value\"}");
        assertThat(converter.convert(null)).isNull();
    }

    @Test
    void nullConverterColumnReturnsStringConverter() {
        ValueConverter converter = provider.converter(null, null);
        assertThat(converter.convert("hello")).isEqualTo("hello");
        assertThat(converter.convert(null)).isNull();
    }

    @Test
    void defaultConverterReturnsToString() {
        Column col = column("SOMEFUTURETYPE");
        Schema schema = provider.schemaBuilder(col).build();
        Field field = new Field("test", 0, schema);
        ValueConverter converter = provider.converter(col, field);

        assertThat(converter.convert(42)).isEqualTo("42");
        assertThat(converter.convert(null)).isNull();
    }

    private static Column column(String typeName) {
        return Column.editor()
                .name("test_col")
                .type(typeName)
                .jdbcType(java.sql.Types.OTHER)
                .create();
    }

    // ---------------------------------------------------------------------------------------
    // Required-field regression (debezium/dbz#2253): NOT NULL JSONB and VECTOR columns must
    // still map to optional value fields so backlog events without those columns convert.
    // ---------------------------------------------------------------------------------------

    @Test
    void notNullJsonbAndVectorFieldsAreOptional() {
        TableSchema tableSchema = schemaFor(tableWithNotNullJsonbAndVector());
        assertThat(tableSchema.valueSchema().field("doc").schema().isOptional()).isTrue();
        assertThat(tableSchema.valueSchema().field("emb").schema().isOptional()).isTrue();
    }

    @Test
    void eventLackingNotNullJsonbAndVectorValuesConvertsWithSchemasEnabled() throws Exception {
        TableSchema tableSchema = schemaFor(tableWithNotNullJsonbAndVector());

        // An event written before doc and emb existed carries only id; the emitter supplies null
        // for the absent columns.
        Struct value = tableSchema.valueFromColumnData(new Object[]{ 42L, null, null });

        try (JsonConverter jsonConverter = new JsonConverter()) {
            Map<String, Object> converterConfig = new HashMap<>();
            converterConfig.put("schemas.enable", "true");
            converterConfig.put("converter.type", "value");
            jsonConverter.configure(converterConfig);
            byte[] serialized = jsonConverter.fromConnectData("test.public.diag", tableSchema.valueSchema(), value);
            assertThat(serialized).isNotEmpty();
        }
    }

    private Table tableWithNotNullJsonbAndVector() {
        return Table.editor()
                .tableId(new TableId("defaultdb", "public", "diag"))
                .addColumn(Column.editor()
                        .name("id")
                        .type("INT8")
                        .jdbcType(Types.BIGINT)
                        .optional(false)
                        .create())
                .addColumn(Column.editor()
                        .name("doc")
                        .type("JSONB")
                        .jdbcType(Types.OTHER)
                        .optional(false)
                        .create())
                .addColumn(Column.editor()
                        .name("emb")
                        .type("VECTOR")
                        .jdbcType(Types.OTHER)
                        .optional(false)
                        .create())
                .setPrimaryKeyNames("id")
                .create();
    }

    private TableSchema schemaFor(Table table) {
        return schemaFor(table, BinaryHandlingMode.BYTES);
    }

    @SuppressWarnings("unchecked")
    private TableSchema schemaFor(Table table, BinaryHandlingMode binaryMode) {
        Configuration config = Configuration.create()
                .with("database.hostname", "localhost")
                .with("database.port", "26257")
                .with("database.user", "root")
                .with("database.password", "")
                .with("database.dbname", "defaultdb")
                .with("topic.prefix", "test")
                .build();
        CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);
        TopicNamingStrategy<TableId> topicNamingStrategy = connectorConfig.getTopicNamingStrategy(CommonConnectorConfig.TOPIC_NAMING_STRATEGY);
        CockroachDBValueConverterProvider valueConverterProvider = new CockroachDBValueConverterProvider(binaryMode);
        TableSchemaBuilder tableSchemaBuilder = new TableSchemaBuilder(
                valueConverterProvider,
                new CockroachDBDefaultValueConverter(valueConverterProvider),
                connectorConfig.schemaNameAdjuster(),
                new CustomConverterRegistry(Collections.emptyList()),
                connectorConfig.getSourceInfoStructMaker().schema(),
                connectorConfig.getFieldNamer(),
                false,
                connectorConfig.getEventConvertingFailureHandlingMode());
        TableSchema tableSchema = tableSchemaBuilder.create(topicNamingStrategy, table, null, null, null);
        assertThat(tableSchema.valueSchema().type()).isEqualTo(Schema.Type.STRUCT);
        return tableSchema;
    }

    // ---------------------------------------------------------------------------------------
    // Binary handling (debezium/dbz#2310): BYTES columns honor binary.handling.mode in both
    // the schema mapping and the value conversion. Input can be decoded bytes from the
    // emitter or the raw changefeed hex literal.
    // ---------------------------------------------------------------------------------------

    @Test
    void bytesSchemaAndConverterFollowBinaryHandlingMode() {
        Column col = Column.editor().name("b").type("BYTES").jdbcType(Types.BINARY).optional(true).create();
        byte[] raw = new byte[]{ 0x01, (byte) 0xff };

        CockroachDBValueConverterProvider bytesMode = new CockroachDBValueConverterProvider(
                io.debezium.config.CommonConnectorConfig.BinaryHandlingMode.BYTES);
        assertThat(bytesMode.schemaBuilder(col).build().type()).isEqualTo(Schema.Type.BYTES);
        Object asBytes = bytesMode.converter(col, field(col, bytesMode)).convert(raw);
        assertThat(asBytes).isInstanceOf(java.nio.ByteBuffer.class);
        assertThat(((java.nio.ByteBuffer) asBytes).array()).containsExactly(0x01, 0xff);

        CockroachDBValueConverterProvider hexMode = new CockroachDBValueConverterProvider(
                io.debezium.config.CommonConnectorConfig.BinaryHandlingMode.HEX);
        assertThat(hexMode.schemaBuilder(col).build().type()).isEqualTo(Schema.Type.STRING);
        assertThat(hexMode.converter(col, field(col, hexMode)).convert(raw)).isEqualTo("01ff");

        CockroachDBValueConverterProvider base64Mode = new CockroachDBValueConverterProvider(
                io.debezium.config.CommonConnectorConfig.BinaryHandlingMode.BASE64);
        assertThat(base64Mode.schemaBuilder(col).build().type()).isEqualTo(Schema.Type.STRING);
        assertThat(base64Mode.converter(col, field(col, base64Mode)).convert(raw)).isEqualTo("Af8=");
    }

    @Test
    void bytesConverterDecodesRawChangefeedLiteral() {
        // Defensive path: if the raw hex literal reaches the converter, it decodes it too.
        Column col = Column.editor().name("b").type("BYTES").jdbcType(Types.BINARY).optional(true).create();
        CockroachDBValueConverterProvider bytesMode = new CockroachDBValueConverterProvider(
                io.debezium.config.CommonConnectorConfig.BinaryHandlingMode.BYTES);
        Object converted = bytesMode.converter(col, field(col, bytesMode)).convert("\\x01ff");
        assertThat(converted).isInstanceOf(java.nio.ByteBuffer.class);
        assertThat(((java.nio.ByteBuffer) converted).array()).containsExactly(0x01, 0xff);
    }

    private org.apache.kafka.connect.data.Field field(Column col, CockroachDBValueConverterProvider p) {
        return new org.apache.kafka.connect.data.Field(col.name(), 0, p.schemaBuilder(col).build());
    }

    // ---------------------------------------------------------------------------------------
    // Default of a BYTES column (debezium/dbz#3249): the schema of a table whose BYTES
    // column has a default has to build with every binary.handling.mode, and the default has
    // to be the value of the default in the form of the emitted values. With base64 or hex the
    // schema did not build, so the task did not start.
    // ---------------------------------------------------------------------------------------

    @Test
    void schemaOfBytesColumnWithDefaultBuildsWithEveryBinaryHandlingMode() {
        Table table = Table.editor()
                .tableId(new TableId("defaultdb", "public", "files"))
                .addColumn(Column.editor().name("id").type("INT8").jdbcType(Types.BIGINT).optional(false).create())
                .addColumn(Column.editor().name("b").type("BYTES").jdbcType(Types.BINARY).optional(true)
                        .defaultValueExpression("'\\x0102ff':::BYTES").create())
                .setPrimaryKeyNames("id")
                .create();

        Object bytesDefault = schemaFor(table, BinaryHandlingMode.BYTES).valueSchema().field("b").schema().defaultValue();
        assertThat(bytesDefault).isInstanceOf(ByteBuffer.class);
        assertThat(((ByteBuffer) bytesDefault).array()).containsExactly(0x01, 0x02, 0xff);

        assertThat(schemaFor(table, BinaryHandlingMode.BASE64).valueSchema().field("b").schema().defaultValue()).isEqualTo("AQL/");
        assertThat(schemaFor(table, BinaryHandlingMode.BASE64_URL_SAFE).valueSchema().field("b").schema().defaultValue()).isEqualTo("AQL_");
        assertThat(schemaFor(table, BinaryHandlingMode.HEX).valueSchema().field("b").schema().defaultValue()).isEqualTo("0102ff");
    }

    @Test
    void recordWithBytesDefaultSerializesWithEveryBinaryHandlingMode() throws Exception {
        Table table = Table.editor()
                .tableId(new TableId("defaultdb", "public", "files"))
                .addColumn(Column.editor().name("id").type("INT8").jdbcType(Types.BIGINT).optional(false).create())
                .addColumn(Column.editor().name("b").type("BYTES").jdbcType(Types.BINARY).optional(true)
                        .defaultValueExpression("'\\x0102ff':::BYTES").create())
                .setPrimaryKeyNames("id")
                .create();

        for (BinaryHandlingMode mode : BinaryHandlingMode.values()) {
            TableSchema tableSchema = schemaFor(table, mode);
            Struct value = tableSchema.valueFromColumnData(new Object[]{ 1L, new byte[]{ 0x0a } });
            try (JsonConverter jsonConverter = new JsonConverter()) {
                Map<String, Object> converterConfig = new HashMap<>();
                converterConfig.put("schemas.enable", "true");
                converterConfig.put("converter.type", "value");
                jsonConverter.configure(converterConfig);
                assertThat(jsonConverter.fromConnectData("test.public.files", tableSchema.valueSchema(), value)).as(mode.getValue()).isNotEmpty();
            }
        }
    }

    // ---------------------------------------------------------------------------------------
    // Columns that bound the chunks of an incremental snapshot (debezium/dbz#3243):
    // the row has the value of a changefeed event together with the text that the next chunk
    // query needs, and the record gets the value.
    // ---------------------------------------------------------------------------------------

    @Test
    void recordOfASnapshotRowHasTheValueOfAColumnThatBoundsTheChunks() {
        Table table = Table.editor()
                .tableId(new TableId("defaultdb", "public", "events"))
                .addColumn(Column.editor().name("at").type("TIMESTAMPTZ").jdbcType(Types.TIMESTAMP_WITH_TIMEZONE).optional(false).create())
                .addColumn(Column.editor().name("id").type("INT8").jdbcType(Types.BIGINT).optional(false).create())
                .addColumn(Column.editor().name("note").type("STRING").jdbcType(Types.VARCHAR).optional(true).create())
                .setPrimaryKeyNames("at", "id")
                .create();
        TableSchema tableSchema = schemaFor(table);
        Object[] event = { "2026-06-08T09:01:45.883123Z", 7L, "n" };
        Object[] snapshotRow = {
                new SnapshotKeyValue("2026-06-08T09:01:45.883123Z", "2026-06-08T09:01:45.883123Z"),
                new SnapshotKeyValue(7L, "7"),
                "n" };

        assertThat(tableSchema.keyFromColumnData(snapshotRow)).isEqualTo(tableSchema.keyFromColumnData(event));
        assertThat(tableSchema.valueFromColumnData(snapshotRow)).isEqualTo(tableSchema.valueFromColumnData(event));
        assertThat(tableSchema.keyFromColumnData(snapshotRow).getInt64("id")).isEqualTo(7L);
    }

    @Test
    void converterOfEveryTypeTakesTheValueOfAColumnThatBoundsTheChunks() {
        CockroachDBValueConverterProvider provider = new CockroachDBValueConverterProvider();
        Map<String, Object> values = new HashMap<>();
        values.put("BOOL", true);
        values.put("INT2", (short) 2);
        values.put("INT4", 4);
        values.put("INT8", 8L);
        values.put("FLOAT8", 1.5d);
        values.put("DECIMAL", "1.50");
        values.put("STRING", "text");
        values.put("UUID", "123e4567-e89b-12d3-a456-426614174000");
        values.put("TIMESTAMP", "2026-06-08T11:01:45.883123");
        values.put("TIMESTAMPTZ", "2026-06-08T09:01:45.883123Z");
        values.put("TIME", "11:01:45.883123");
        values.put("TIMETZ", "11:01:45.883123+02:00");
        values.put("DATE", "2026-06-08");
        values.put("BYTES", new byte[]{ 1, 2 });
        values.put("JSONB", "{\"a\": 1}");
        values.put("crdb_internal_region", "us-east1");

        values.forEach((type, value) -> {
            Column column = column(type);
            Field field = new Field("test_col", 0, provider.schemaBuilder(column).build());
            ValueConverter converter = provider.converter(column, field);
            assertThat(converter.convert(new SnapshotKeyValue(value, "text of the bound"))).as(type).isEqualTo(converter.convert(value));
            assertThat(converter.convert(value)).as(type).isNotNull();
        });
    }

    // ---------------------------------------------------------------------------------------
    // Values at the edges of the temporal types (debezium/dbz#3253). The converter gets
    // the value that the record emitter has read from the event, and it reads the text of an
    // event itself when it gets that.
    // ---------------------------------------------------------------------------------------

    @Test
    void temporalValueAtTheEdgeThatTheRecordEmitterHasReadIsKept() {
        assertThat(converterOf("DATE").convert(-2147472691)).isEqualTo(-2147472691);
        assertThat(converterOf("TIMESTAMP").convert(Long.MAX_VALUE)).isEqualTo(Long.MAX_VALUE);
        assertThat(converterOf("TIMESTAMP").convert(Long.MIN_VALUE)).isEqualTo(Long.MIN_VALUE);
        assertThat(converterOf("TIMESTAMPTZ").convert("infinity")).isEqualTo("infinity");
        assertThat(converterOf("TIMESTAMPTZ").convert("-infinity")).isEqualTo("-infinity");
        assertThat(converterOf("TIMESTAMPTZ").convert("+10000-01-01T00:00:00Z")).isEqualTo("+10000-01-01T00:00:00Z");
        assertThat(converterOf("TIMESTAMPTZ").convert("-0043-03-15T12:00:00Z")).isEqualTo("-0043-03-15T12:00:00Z");
        assertThat(converterOf("TIME").convert(86_400_000_000L)).isEqualTo(86_400_000_000L);
        assertThat(converterOf("TIMETZ").convert("24:00:00Z")).isEqualTo("24:00:00Z");
        assertThat(converterOf("TIMETZ").convert("00:00:00-15:59")).isEqualTo("00:00:00-15:59");
    }

    @Test
    void temporalTextAtTheEdgeIsConverted() {
        // An infinite DATE stays null: the Debezium JDBC sink fails at the value of the PostgreSQL connector.
        assertThat(converterOf("DATE").convert("infinity")).isNull();
        assertThat(converterOf("DATE").convert("-infinity")).isEqualTo(-2147472691);
        assertThat(converterOf("DATE").convert("0044-03-15 BC")).isEqualTo((int) LocalDate.of(-43, 3, 15).toEpochDay());
        assertThat(converterOf("DATE").convert("10000-01-01")).isEqualTo((int) LocalDate.of(10000, 1, 1).toEpochDay());
        assertThat(converterOf("TIMESTAMP").convert("294277-01-01T23:59:59.999999")).isEqualTo(Long.MAX_VALUE);
        assertThat(converterOf("TIMESTAMP").convert("-4714-11-23T00:00:00")).isEqualTo(Long.MIN_VALUE);
        assertThat(converterOf("TIMESTAMP").convert("10000-01-01T00:00:00")).isEqualTo(253402300800000000L);
        assertThat(converterOf("TIMESTAMPTZ").convert("294277-01-01T23:59:59.999999Z")).isEqualTo("infinity");
        assertThat(converterOf("TIMESTAMPTZ").convert("-4714-11-23T00:00:00Z")).isEqualTo("-infinity");
        assertThat(converterOf("TIMESTAMPTZ").convert("10000-01-01T00:00:00Z")).isEqualTo("+10000-01-01T00:00:00Z");
        assertThat(converterOf("TIME").convert("24:00:00")).isEqualTo(86_400_000_000L);
        assertThat(converterOf("TIMETZ").convert("24:00:00+00")).isEqualTo("24:00:00Z");
        assertThat(converterOf("TIMETZ").convert("24:00:00-15:59")).isEqualTo("00:00:00-15:59");
    }

    private ValueConverter converterOf(String typeName) {
        Column column = column(typeName);
        return provider.converter(column, new Field("test_col", 0, provider.schemaBuilder(column).build()));
    }
}
