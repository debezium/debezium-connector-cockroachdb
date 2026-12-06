/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;
import java.time.LocalDate;
import java.util.List;
import java.util.Locale;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.config.Configuration;
import io.debezium.connector.cockroachdb.serialization.ChangefeedJsonMapper;
import io.debezium.data.Envelope;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.util.Clock;

/**
 * Unit tests for {@link CockroachDBChangeRecordEmitter#extractColumnValues(JsonNode, List)}, the
 * mapping from an enriched changefeed row to Java values aligned with the column schema types.
 * Temporal value/normalization rules are covered by {@link CockroachDBTemporalConversionsTest}.
 *
 * <p>Also carries the emitter-level regression tests: DECIMAL values must retain the exact
 * source digits instead of being double-rounded (debezium/dbz#2256), and deletes without a
 * before image must derive the record key from the changefeed message key so key conversion
 * does not fail on the required key schema (debezium/dbz#2267).</p>
 *
 * @author Virag Tripathi
 */
public class CockroachDBChangeRecordEmitterTest {

    @Test
    public void shouldExtractTemporalColumnValuesWithCorrectJavaTypes() throws Exception {
        // Real CockroachDB enriched changefeed output for each temporal type (captured from v25.4.13).
        String json = "{\"d\":\"2026-06-08\",\"id\":1,\"tm\":\"11:01:45.883\",\"tmtz\":\"11:01:45.883+02\","
                + "\"ts\":\"2026-06-08T11:01:45.883\",\"tstz\":\"2026-06-08T09:01:45.883Z\"}";
        JsonNode node = new ObjectMapper().readTree(json);
        List<Column> columns = List.of(
                Column.editor().name("ts").type("TIMESTAMP").create(),
                Column.editor().name("tstz").type("TIMESTAMPTZ").create(),
                Column.editor().name("tm").type("TIME").create(),
                Column.editor().name("tmtz").type("TIMETZ").create(),
                Column.editor().name("d").type("DATE").create());

        Object[] values = CockroachDBChangeRecordEmitter.extractColumnValues(node, columns);

        // TIMESTAMP (without tz) -> MicroTimestamp (Long micros); must not be null (the original bug).
        assertThat(values[0]).isInstanceOf(Long.class);
        // TIMESTAMPTZ -> ZonedTimestamp (String); a Z value already satisfies ISO_OFFSET_DATE_TIME.
        assertThat(values[1]).isEqualTo("2026-06-08T09:01:45.883Z");
        // TIME -> MicroTime (Long micros since midnight).
        assertThat(values[2]).isEqualTo(39_705_883_000L);
        // TIMETZ -> ZonedTime (String); the CockroachDB hour-only "+02" offset is normalized to
        // "+02:00" so it parses with the ZonedTime (ISO_OFFSET_TIME) formatter downstream.
        assertThat(values[3]).isEqualTo("11:01:45.883+02:00");
        // DATE -> Date (Integer days since epoch).
        assertThat(values[4]).isInstanceOf(Integer.class);
    }

    @Test
    public void shouldReturnNullForNullJsonColumnValues() throws Exception {
        String json = "{\"id\":1,\"tstz\":null,\"tmtz\":null}";
        JsonNode node = new ObjectMapper().readTree(json);
        List<Column> columns = List.of(
                Column.editor().name("tstz").type("TIMESTAMPTZ").create(),
                Column.editor().name("tmtz").type("TIMETZ").create());

        Object[] values = CockroachDBChangeRecordEmitter.extractColumnValues(node, columns);

        assertThat(values[0]).isNull();
        assertThat(values[1]).isNull();
    }

    // ---------------------------------------------------------------------------------------
    // DECIMAL precision regression (debezium/dbz#2256): changefeed JSON carries DECIMAL values
    // as JSON numbers with full precision; parsing them into a Java double silently rounds
    // anything above roughly 15 to 17 significant digits. The payloads below are exactly what
    // a CockroachDB v25.4 changefeed emits for DECIMAL(28,18), DECIMAL(16,6), and DECIMAL(14,4).
    // ---------------------------------------------------------------------------------------

    private static final String CHANGEFEED_AFTER = "{"
            + "\"id\": 1, "
            + "\"trade_dt_qty\": 9999999999.999999999000000000, "
            + "\"cost_basis\": 9999999999.999999, "
            + "\"seg_memo_qty\": 9999.9999"
            + "}";

    @Test
    public void decimalValuesRetainSourcePrecision() throws Exception {
        JsonNode after = ChangefeedJsonMapper.create().readTree(CHANGEFEED_AFTER);
        List<Column> columns = List.of(
                column("id", "INT8", Types.BIGINT),
                column("trade_dt_qty", "DECIMAL", Types.NUMERIC),
                column("cost_basis", "DECIMAL", Types.NUMERIC),
                column("seg_memo_qty", "DECIMAL", Types.NUMERIC));

        Object[] values = CockroachDBChangeRecordEmitter.extractColumnValues(after, columns);

        assertThat(values[0]).isEqualTo(1L);
        assertThat(values[1]).isEqualTo("9999999999.999999999000000000");
        assertThat(values[2]).isEqualTo("9999999999.999999");
        assertThat(values[3]).isEqualTo("9999.9999");
    }

    @Test
    public void decAliasRetainsSourcePrecision() throws Exception {
        JsonNode node = ChangefeedJsonMapper.create().readTree("{\"v\": 9999999999.999999999}");
        Object[] values = CockroachDBChangeRecordEmitter.extractColumnValues(
                node, List.of(column("v", "DEC", Types.NUMERIC)));
        assertThat(values[0]).isEqualTo("9999999999.999999999");
    }

    @Test
    public void decimalValuesAvoidScientificNotation() throws Exception {
        JsonNode node = ChangefeedJsonMapper.create().readTree(
                "{\"tiny\": 0.000000000000000001, \"large\": 12345678901234567890.123456789}");
        Object[] values = CockroachDBChangeRecordEmitter.extractColumnValues(
                node, List.of(
                        column("tiny", "DECIMAL", Types.NUMERIC),
                        column("large", "NUMERIC", Types.NUMERIC)));
        assertThat(values[0]).isEqualTo("0.000000000000000001");
        assertThat(values[1]).isEqualTo("12345678901234567890.123456789");
    }

    // ---------------------------------------------------------------------------------------
    // Delete key regression (debezium/dbz#2267): changefeeds created without the diff option
    // send deletes with after: null and no before, so the old column values used to build the
    // record key must fall back to the changefeed message key.
    // ---------------------------------------------------------------------------------------

    @Test
    public void deleteWithoutBeforeImageDerivesOldValuesFromMessageKey() throws Exception {
        Table table = table();
        JsonNode keyNode = ChangefeedJsonMapper.create()
                .readTree("{\"id\": \"eb646131-90f5-4788-a8f6-8698fb6431fd\"}");

        CockroachDBChangeRecordEmitter emitter = emitter(table, keyNode);

        Object[] oldValues = emitter.getOldColumnValues();
        assertThat(oldValues).isNotNull();
        assertThat(oldValues[0]).isEqualTo("eb646131-90f5-4788-a8f6-8698fb6431fd");
        assertThat(oldValues[1]).isNull();
    }

    @Test
    public void deleteWithoutBeforeImageDerivesOldValuesFromArrayMessageKey() throws Exception {
        // Sinkless changefeeds deliver the key as a JSON array in primary key column order.
        JsonNode keyNode = ChangefeedJsonMapper.create()
                .readTree("[\"a0604d58-e0e8-419a-a2d7-1cb8c94ac4ee\"]");
        CockroachDBChangeRecordEmitter emitter = emitter(table(), keyNode);

        Object[] oldValues = emitter.getOldColumnValues();
        assertThat(oldValues).isNotNull();
        assertThat(oldValues[0]).isEqualTo("a0604d58-e0e8-419a-a2d7-1cb8c94ac4ee");
        assertThat(oldValues[1]).isNull();
    }

    @Test
    public void deleteWithoutBeforeImageAndWithoutMessageKeyStaysNull() {
        CockroachDBChangeRecordEmitter emitter = emitter(table(), null);
        assertThat(emitter.getOldColumnValues()).isNull();
    }

    private static Column column(String name, String typeName, int jdbcType) {
        return Column.editor()
                .name(name)
                .type(typeName)
                .jdbcType(jdbcType)
                .optional(true)
                .create();
    }

    private static Table table() {
        return Table.editor()
                .tableId(new TableId("demodb", "public", "orders"))
                .addColumn(Column.editor().name("id").type("UUID").jdbcType(Types.OTHER).optional(false).create())
                .addColumn(Column.editor().name("name").type("STRING").jdbcType(Types.VARCHAR).optional(true).create())
                .setPrimaryKeyNames("id")
                .create();
    }

    private static CockroachDBChangeRecordEmitter emitter(Table table, JsonNode keyNode) {
        return emitter(table, Envelope.Operation.DELETE, null, null, keyNode);
    }

    private static CockroachDBChangeRecordEmitter emitter(Table table, Envelope.Operation operation, JsonNode afterNode, JsonNode beforeNode,
                                                          JsonNode keyNode) {
        Configuration config = Configuration.create()
                .with("database.hostname", "localhost")
                .with("database.port", "26257")
                .with("database.user", "root")
                .with("database.password", "")
                .with("database.dbname", "demodb")
                .with("topic.prefix", "test")
                .build();
        CockroachDBConnectorConfig connectorConfig = new CockroachDBConnectorConfig(config);
        CockroachDBOffsetContext offsetContext = new CockroachDBOffsetContext(connectorConfig);
        return new CockroachDBChangeRecordEmitter(
                new CockroachDBPartition("test"), offsetContext, Clock.system(),
                connectorConfig, table, operation, afterNode, beforeNode, keyNode);
    }

    // ---------------------------------------------------------------------------------------
    // BYTES regression (debezium/dbz#2310): enriched changefeeds encode BYTES as the bytea
    // hex literal ("\\x01ff", captured from v25.4.13). The extracted value must be the
    // decoded bytes, or Connect rejects the String against the BYTES schema and the field
    // is emitted as null.
    // ---------------------------------------------------------------------------------------

    @Test
    public void bytesValuesDecodeFromChangefeedHexLiteral() throws Exception {
        JsonNode node = new ObjectMapper().readTree(
                "{\"taxlot_id\": \"\\\\xf925e84ec3444ce383785556b60dd048\", \"parent_id\": \"\\\\x01ff\", \"empty\": \"\\\\x\"}");
        List<Column> columns = List.of(
                column("taxlot_id", "BYTES", Types.BINARY),
                column("parent_id", "BYTEA", Types.BINARY),
                column("empty", "BYTES", Types.BINARY));

        Object[] values = CockroachDBChangeRecordEmitter.extractColumnValues(node, columns);

        assertThat(values[0]).isInstanceOf(byte[].class);
        assertThat((byte[]) values[0]).containsExactly(
                0xf9, 0x25, 0xe8, 0x4e, 0xc3, 0x44, 0x4c, 0xe3, 0x83, 0x78, 0x55, 0x56, 0xb6, 0x0d, 0xd0, 0x48);
        assertThat((byte[]) values[1]).containsExactly(0x01, 0xff);
        assertThat((byte[]) values[2]).isEmpty();
    }

    @Test
    public void deleteKeyWithBytesPrimaryKeyDecodesToBytes() throws Exception {
        Table table = Table.editor()
                .tableId(new TableId("demodb", "public", "tax_cost_basis"))
                .addColumn(Column.editor().name("taxlot_id").type("BYTES").jdbcType(Types.BINARY).optional(false).create())
                .addColumn(Column.editor().name("note").type("STRING").jdbcType(Types.VARCHAR).optional(true).create())
                .setPrimaryKeyNames("taxlot_id")
                .create();
        JsonNode keyNode = ChangefeedJsonMapper.create()
                .readTree("{\"taxlot_id\": \"\\\\x01ff\"}");

        CockroachDBChangeRecordEmitter emitter = emitter(table, keyNode);

        Object[] oldValues = emitter.getOldColumnValues();
        assertThat(oldValues).isNotNull();
        assertThat(oldValues[0]).isInstanceOf(byte[].class);
        assertThat((byte[]) oldValues[0]).containsExactly(0x01, 0xff);
    }

    // ---------------------------------------------------------------------------------------
    // JSONB values (debezium/dbz#3248): a changefeed writes a JSONB value into the event
    // as JSON, so a JSONB string arrives as a JSON string. The emitted value is the JSON text
    // of the JSONB value. For a string that is the text with its quotes and escapes, as for
    // every other kind of JSONB value, and as an incremental snapshot reads it.
    // ---------------------------------------------------------------------------------------

    @Test
    public void jsonbValuesAreEmittedAsTheirJsonText() throws Exception {
        JsonNode node = ChangefeedJsonMapper.create().readTree("{"
                + "\"text\": \"abc\", "
                + "\"object\": {\"a\": 1}, "
                + "\"number\": 1.50, "
                + "\"bool\": true, "
                + "\"array\": [1, \"x\"], "
                + "\"empty\": \"\", "
                + "\"escapes\": \"line\\nbreak \\\"quoted\\\"\"}");
        List<Column> columns = List.of(
                column("text", "JSONB", Types.OTHER),
                column("object", "JSONB", Types.OTHER),
                column("number", "JSONB", Types.OTHER),
                column("bool", "JSONB", Types.OTHER),
                column("array", "JSONB", Types.OTHER),
                column("empty", "JSON", Types.OTHER),
                column("escapes", "JSONB", Types.OTHER));

        Object[] values = CockroachDBChangeRecordEmitter.extractColumnValues(node, columns);

        assertThat(values[0]).isEqualTo("\"abc\"");
        assertThat(values[1]).isEqualTo("{\"a\":1}");
        assertThat(values[2]).isEqualTo("1.50");
        assertThat(values[3]).isEqualTo("true");
        assertThat(values[4]).isEqualTo("[1,\"x\"]");
        assertThat(values[5]).isEqualTo("\"\"");
        assertThat(values[6]).isEqualTo("\"line\\nbreak \\\"quoted\\\"\"");
    }

    @Test
    public void jsonbStringWhoseTextIsJsonStaysAString() throws Exception {
        // The JSONB string "{\"role\":\"admin\"}" is a string, not an object. Without its quotes
        // a consumer that parses the field would read an object.
        JsonNode node = ChangefeedJsonMapper.create().readTree("{\"doc\": \"{\\\"role\\\":\\\"admin\\\"}\"}");

        Object[] values = CockroachDBChangeRecordEmitter.extractColumnValues(node, List.of(column("doc", "JSONB", Types.OTHER)));

        assertThat(values[0]).isEqualTo("\"{\\\"role\\\":\\\"admin\\\"}\"");
        JsonNode emitted = new ObjectMapper().readTree((String) values[0]);
        assertThat(emitted.isTextual()).isTrue();
        assertThat(emitted.asText()).isEqualTo("{\"role\":\"admin\"}");
    }

    @Test
    public void jsonbValueNestedMoreThanAThousandLevelsIsEmittedAsItsJsonText() throws Exception {
        // CockroachDB stores and emits a JSONB value of any depth (debezium/dbz#3250).
        String arrays = "[".repeat(5_000) + "]".repeat(5_000);
        JsonNode node = ChangefeedJsonMapper.create().readTree("{\"doc\": " + arrays + "}");

        Object[] values = CockroachDBChangeRecordEmitter.extractColumnValues(node, List.of(column("doc", "JSONB", Types.OTHER)));

        assertThat(values[0]).isEqualTo(arrays);
    }

    // ---------------------------------------------------------------------------------------
    // Type names and the default locale (debezium/dbz#3251): the name of a column type
    // is matched in upper case. In Turkish the upper case of "i" is a dotted capital, so with
    // the default locale of such a JVM "decimal", "timestamp", "time" or "int8" matched nothing.
    // ---------------------------------------------------------------------------------------

    @Test
    public void typeNamesAreMatchedIndependentlyOfTheDefaultLocale() throws Exception {
        Locale original = Locale.getDefault();
        Locale.setDefault(Locale.forLanguageTag("tr-TR"));
        try {
            JsonNode node = ChangefeedJsonMapper.create().readTree(
                    "{\"dec\": 0.000000000000000001, \"ts\": \"2026-06-08T11:01:45.883\", \"n\": 7, \"t\": \"11:01:45.883\"}");

            Object[] values = CockroachDBChangeRecordEmitter.extractColumnValues(node, List.of(
                    column("dec", "decimal", Types.NUMERIC),
                    column("ts", "timestamp", Types.TIMESTAMP),
                    column("n", "int8", Types.BIGINT),
                    column("t", "time", Types.TIME)));

            assertThat(values[0]).isEqualTo("0.000000000000000001");
            assertThat(values[1]).isInstanceOf(Long.class);
            assertThat(values[2]).isEqualTo(7L);
            assertThat(values[3]).isEqualTo(39_705_883_000L);
        }
        finally {
            Locale.setDefault(original);
        }
    }

    @Test
    public void stringColumnsKeepTheirTextUnquoted() throws Exception {
        JsonNode node = ChangefeedJsonMapper.create().readTree("{\"s\": \"abc\", \"u\": \"f47ac10b-58cc-4372-a567-0e02b2c3d479\"}");

        Object[] values = CockroachDBChangeRecordEmitter.extractColumnValues(node,
                List.of(column("s", "STRING", Types.VARCHAR), column("u", "UUID", Types.OTHER)));

        assertThat(values[0]).isEqualTo("abc");
        assertThat(values[1]).isEqualTo("f47ac10b-58cc-4372-a567-0e02b2c3d479");
    }

    // ---------------------------------------------------------------------------------------
    // Virtual column in the primary key (debezium/dbz#3246): a row image does not
    // carry a virtual computed column, and the changefeed message key carries every column of
    // the primary key. Without the value from the message key a create or an update had a
    // record key with null in it, and a delete without a before image the key of the row.
    // The key and the row images are as CockroachDB v25.4 emits them for
    // PRIMARY KEY (lname, a) with lname AS (lower(name)) VIRTUAL.
    // ---------------------------------------------------------------------------------------

    private static Table people() {
        return Table.editor()
                .tableId(new TableId("demodb", "public", "people"))
                .addColumn(Column.editor().name("a").type("INT8").jdbcType(Types.BIGINT).optional(false).create())
                .addColumn(Column.editor().name("name").type("STRING").jdbcType(Types.VARCHAR).optional(true).create())
                .addColumn(Column.editor().name("lname").type("STRING").jdbcType(Types.VARCHAR).optional(false).create())
                .setPrimaryKeyNames("lname", "a")
                .create();
    }

    @Test
    public void primaryKeyColumnThatTheRowImageLacksComesFromTheMessageKey() throws Exception {
        ObjectMapper mapper = ChangefeedJsonMapper.create();
        JsonNode key = mapper.readTree("{\"lname\": \"ann\", \"a\": 1}");
        JsonNode after = mapper.readTree("{\"a\": 1, \"name\": \"Ann\"}");

        Object[] values = emitter(people(), Envelope.Operation.CREATE, after, null, key).getNewColumnValues();

        assertThat(values).containsExactly(1L, "Ann", "ann");
    }

    @Test
    public void beforeImageIsCompletedFromTheMessageKeyAsWell() throws Exception {
        ObjectMapper mapper = ChangefeedJsonMapper.create();
        JsonNode key = mapper.readTree("{\"lname\": \"ann\", \"a\": 1}");
        JsonNode before = mapper.readTree("{\"a\": 1, \"name\": \"Ann\"}");
        JsonNode after = mapper.readTree("{\"a\": 1, \"name\": \"ANN\"}");

        CockroachDBChangeRecordEmitter emitter = emitter(people(), Envelope.Operation.UPDATE, after, before, key);

        assertThat(emitter.getOldColumnValues()).containsExactly(1L, "Ann", "ann");
        assertThat(emitter.getNewColumnValues()).containsExactly(1L, "ANN", "ann");
    }

    @Test
    public void eventOfAChangefeedThatSetsVirtualColumnsToNullHasNoValueForAVirtualKeyColumn() throws Exception {
        // The event of CockroachDB v25.4 with virtual_columns = 'null': the row carries the column as null,
        // and the message key leaves it out. The connector refuses the option for such a table when it starts.
        ObjectMapper mapper = ChangefeedJsonMapper.create();
        JsonNode key = mapper.readTree("{\"a\": 1}");
        JsonNode after = mapper.readTree("{\"a\": 1, \"lname\": null, \"name\": \"Ann\"}");

        Object[] values = emitter(people(), Envelope.Operation.CREATE, after, null, key).getNewColumnValues();

        assertThat(values).containsExactly(1L, "Ann", null);
    }

    @Test
    public void arrayMessageKeyIsReadByTheColumnsOfThePrimaryIndex() throws Exception {
        // The key of the wrapped envelope for PRIMARY KEY (id) USING HASH is [shard, id], in the order of the
        // primary index. The table of the connector has no shard column, and its record key is (id).
        ObjectMapper mapper = ChangefeedJsonMapper.create();
        JsonNode key = CockroachDBChangeRecordEmitter.keyByColumnName(mapper.readTree("[11, \"eb646131-90f5-4788-a8f6-8698fb6431fd\"]"),
                List.of("crdb_internal_id_shard_16", "id"));

        assertThat(key).isEqualTo(mapper.readTree("{\"crdb_internal_id_shard_16\": 11, \"id\": \"eb646131-90f5-4788-a8f6-8698fb6431fd\"}"));
        Object[] oldValues = emitter(table(), key).getOldColumnValues();
        assertThat(oldValues).isNotNull();
        assertThat(oldValues[0]).isEqualTo("eb646131-90f5-4788-a8f6-8698fb6431fd");
    }

    @Test
    public void messageKeyThatIsNoArrayOfTheKeyColumnsStaysAsItIs() throws Exception {
        ObjectMapper mapper = ChangefeedJsonMapper.create();
        JsonNode named = mapper.readTree("{\"id\": 7}");
        JsonNode other = mapper.readTree("[11, 7, 3]");

        assertThat(CockroachDBChangeRecordEmitter.keyByColumnName(named, List.of("crdb_internal_id_shard_16", "id"))).isSameAs(named);
        assertThat(CockroachDBChangeRecordEmitter.keyByColumnName(other, List.of("crdb_internal_id_shard_16", "id"))).isSameAs(other);
        assertThat(CockroachDBChangeRecordEmitter.keyByColumnName(null, List.of("id"))).isNull();
    }

    @Test
    public void arrayMessageKeyOfAnotherLengthThanTheRecordKeyIsNotReadByPosition() throws Exception {
        // Read by position, the shard value would be taken for the id.
        JsonNode key = ChangefeedJsonMapper.create().readTree("[11, \"eb646131-90f5-4788-a8f6-8698fb6431fd\"]");

        assertThat(emitter(table(), key).getOldColumnValues()).isNull();
    }

    @Test
    public void onlyPrimaryKeyColumnsComeFromTheMessageKey() throws Exception {
        ObjectMapper mapper = ChangefeedJsonMapper.create();
        JsonNode key = mapper.readTree("{\"lname\": \"ann\", \"a\": 1, \"name\": \"no key column\"}");
        JsonNode after = mapper.readTree("{\"a\": 1, \"lname\": \"from the row\", \"name\": null}");

        Object[] values = emitter(people(), Envelope.Operation.CREATE, after, null, key).getNewColumnValues();

        // The value of the row image stays, and a column outside the primary key stays null.
        assertThat(values).containsExactly(1L, null, "from the row");
    }

    @Test
    public void rowImageStaysAsItIsWithoutAMessageKey() throws Exception {
        JsonNode after = ChangefeedJsonMapper.create().readTree("{\"a\": 1, \"name\": \"Ann\"}");

        Object[] values = emitter(people(), Envelope.Operation.CREATE, after, null, null).getNewColumnValues();

        assertThat(values).containsExactly(1L, "Ann", null);
    }

    // ---------------------------------------------------------------------------------------
    // Values at the edges of the temporal types (debezium/dbz#3253): the texts of a
    // changefeed event on CockroachDB v25.4 for infinity, a year before the common era, a year
    // of more than four digits and the end of the day.
    // ---------------------------------------------------------------------------------------

    @Test
    public void temporalValuesAtTheEdgesAreReadFromAnEvent() throws Exception {
        List<Column> columns = List.of(
                Column.editor().name("d").type("DATE").create(),
                Column.editor().name("ts").type("TIMESTAMP").create(),
                Column.editor().name("tstz").type("TIMESTAMPTZ").create(),
                Column.editor().name("t").type("TIME").create(),
                Column.editor().name("ttz").type("TIMETZ").create());

        Object[] infinity = edgeValues("{\"d\": \"infinity\", \"ts\": \"294277-01-01T23:59:59.999999\", "
                + "\"tstz\": \"294277-01-01T23:59:59.999999Z\", \"t\": \"24:00:00\", \"ttz\": \"24:00:00+00\"}", columns);
        // An infinite DATE stays null: the Debezium JDBC sink fails at the value of the PostgreSQL connector.
        assertThat(infinity).containsExactly(null, Long.MAX_VALUE, "infinity", 86_400_000_000L, "24:00:00Z");

        Object[] negativeInfinity = edgeValues("{\"d\": \"-infinity\", \"ts\": \"-4714-11-23T00:00:00\", "
                + "\"tstz\": \"-4714-11-23T00:00:00Z\", \"t\": \"00:00:00\", \"ttz\": \"00:00:00-15:59\"}", columns);
        assertThat(negativeInfinity).containsExactly(-2147472691, Long.MIN_VALUE, "-infinity", 0L, "00:00:00-15:59");

        Object[] beforeCommonEra = edgeValues("{\"d\": \"0044-03-15 BC\", \"ts\": \"-0043-03-15T12:00:00\", "
                + "\"tstz\": \"-0043-03-15T12:00:00Z\", \"t\": \"23:59:59.999999\", \"ttz\": \"24:00:00-15:59\"}", columns);
        assertThat(beforeCommonEra).containsExactly((int) LocalDate.of(-43, 3, 15).toEpochDay(), -63517780800000000L, "-0043-03-15T12:00:00Z",
                86_399_999_999L, "00:00:00-15:59");

        Object[] yearTenThousand = edgeValues("{\"d\": \"10000-01-01\", \"ts\": \"10000-01-01T00:00:00\", "
                + "\"tstz\": \"10000-01-01T00:00:00Z\", \"t\": \"12:00:00\", \"ttz\": \"12:00:00+05:30\"}", columns);
        assertThat(yearTenThousand).containsExactly((int) LocalDate.of(10000, 1, 1).toEpochDay(), 253402300800000000L, "+10000-01-01T00:00:00Z",
                43_200_000_000L, "12:00:00+05:30");
    }

    private static Object[] edgeValues(String rowImage, List<Column> columns) throws Exception {
        return CockroachDBChangeRecordEmitter.extractColumnValues(ChangefeedJsonMapper.create().readTree(rowImage), columns);
    }
}
