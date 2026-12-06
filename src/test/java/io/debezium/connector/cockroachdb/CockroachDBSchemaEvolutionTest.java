/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableEditor;
import io.debezium.relational.TableId;

/**
 * Unit tests for schema evolution detection.
 *
 * @author Virag Tripathi
 */
public class CockroachDBSchemaEvolutionTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private Table buildTable(String... columnDefs) {
        TableId tableId = new TableId("testdb", "public", "test_table");
        TableEditor editor = Table.editor().tableId(tableId);
        int pos = 1;
        for (String colDef : columnDefs) {
            String[] parts = colDef.split(":");
            String name = parts[0];
            boolean nullable = parts.length > 1 && "nullable".equals(parts[1]);
            editor.addColumn(Column.editor()
                    .name(name)
                    .type("STRING")
                    .jdbcType(java.sql.Types.VARCHAR)
                    .optional(nullable)
                    .position(pos++)
                    .create());
        }
        editor.setPrimaryKeyNames(List.of(columnDefs[0].split(":")[0]));
        return editor.create();
    }

    @Test
    public void shouldDetectNoChangeWhenFieldsMatch() throws Exception {
        Table table = buildTable("id", "name", "email:nullable");
        JsonNode data = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\", \"email\": \"a@b.com\"}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table)).isFalse();
    }

    @Test
    public void shouldDetectNoChangeWhenNullableFieldAbsent() throws Exception {
        Table table = buildTable("id", "name", "email:nullable");
        // email is nullable and absent from JSON -- this is normal, not a schema change
        JsonNode data = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\"}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table)).isFalse();
    }

    @Test
    public void shouldDetectNewColumnAdded() throws Exception {
        Table table = buildTable("id", "name");
        // Event has a new "email" field not in the registered schema
        JsonNode data = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\", \"email\": \"a@b.com\"}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table)).isTrue();
    }

    @Test
    public void shouldDetectNonNullableColumnDropped() throws Exception {
        Table table = buildTable("id", "name", "email");
        // "email" is non-nullable but absent from event -> column dropped
        JsonNode data = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\"}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table)).isTrue();
    }

    @Test
    public void shouldDetectColumnRenamed() throws Exception {
        Table table = buildTable("id", "name", "email:nullable");
        // "email" renamed to "email_address" -- old field gone, new field appears
        JsonNode data = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\", \"email_address\": \"a@b.com\"}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table)).isTrue();
    }

    @Test
    public void shouldDetectMultipleColumnsAdded() throws Exception {
        Table table = buildTable("id", "name");
        JsonNode data = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\", \"email\": \"a@b.com\", \"age\": 30}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table)).isTrue();
    }

    @Test
    public void shouldNotFalsePositiveOnNullValues() throws Exception {
        Table table = buildTable("id", "name", "email:nullable");
        // All fields present, email is null
        JsonNode data = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\", \"email\": null}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table)).isFalse();
    }

    @Test
    public void shouldDetectChangeWithEmptyEvent() throws Exception {
        Table table = buildTable("id", "name");
        // Empty object -- id and name are non-nullable and missing
        JsonNode data = MAPPER.readTree("{}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table)).isTrue();
    }

    @Test
    public void shouldHandleSingleColumnTable() throws Exception {
        Table table = buildTable("id");
        JsonNode data = MAPPER.readTree("{\"id\": 1}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table)).isFalse();
    }

    @Test
    public void shouldDetectChangeOnSingleColumnTableWithNewField() throws Exception {
        Table table = buildTable("id");
        JsonNode data = MAPPER.readTree("{\"id\": 1, \"new_col\": \"value\"}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table)).isTrue();
    }

    // ---------------------------------------------------------------------------------------
    // Virtual computed columns (debezium/dbz#3246): a changefeed leaves a virtual
    // column out of an event, or carries it as null with virtual_columns = 'null'. Neither is
    // a change of the table, and reading the table again would give the same answer for the
    // next event, so the connector read the table definition for every event of such a table.
    // ---------------------------------------------------------------------------------------

    @Test
    public void shouldNotTakeAnAbsentVirtualColumnForADroppedColumn() throws Exception {
        // lname is a virtual column of the primary key: the table has it and no row image does.
        Table table = buildTable("id", "name", "lname");
        JsonNode data = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\"}");

        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table, Set.of("lname"), Set.of())).isFalse();
        // The same event is a change for a column that is not virtual.
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table)).isTrue();
    }

    @Test
    public void shouldNotTakeAVirtualColumnThatIsSetToNullForANewColumn() throws Exception {
        // The shard column of a hash-sharded index is no column of the registered table. With
        // virtual_columns = 'null' every event carries it.
        Table table = buildTable("id", "name");
        JsonNode data = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\", \"crdb_internal_name_shard_16\": null}");

        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table, Set.of("crdb_internal_name_shard_16"), Set.of())).isFalse();
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table)).isTrue();
    }

    @Test
    public void shouldTakeAValueOfAColumnThatWasVirtualForAChange() throws Exception {
        // A changefeed never sends a value for a virtual column. A value says that the column is a stored
        // column by now, for example after it was dropped and added again as STORED.
        Table table = buildTable("id", "name");
        Set<String> virtualColumns = Set.of("initial");

        JsonNode stored = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\", \"initial\": \"A\"}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(stored, table, virtualColumns, Set.of())).isTrue();

        JsonNode stillVirtual = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\", \"initial\": null}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(stillVirtual, table, virtualColumns, Set.of())).isFalse();
    }

    @Test
    public void shouldNotReadTheTableAgainForAFieldThatTheTableDefinitionDoesNotHave() throws Exception {
        // CockroachDB v25.4 with virtual_columns = 'null' and an expression index: every event carries the
        // column of the index as null, and no catalog view that the connector reads lists it.
        Table table = buildTable("id", "name");
        JsonNode data = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\", \"crdb_internal_idx_expr\": null}");

        // The first event: the connector reads the table definition.
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table, Set.of(), Set.of())).isTrue();
        // The definition has no such column, so the connector remembers the field.
        assertThat(CockroachDBStreamingChangeEventSource.nullFieldsWithoutColumn(data, table)).containsExactly("crdb_internal_idx_expr");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(data, table, Set.of(), Set.of("crdb_internal_idx_expr"))).isFalse();

        // A value in the field is a change again.
        JsonNode value = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\", \"crdb_internal_idx_expr\": \"alice\"}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(value, table, Set.of(), Set.of("crdb_internal_idx_expr"))).isTrue();
        assertThat(CockroachDBStreamingChangeEventSource.nullFieldsWithoutColumn(value, table)).isEmpty();
    }

    @Test
    public void shouldRememberOnlyNullFieldsThatHaveNoColumn() throws Exception {
        Table table = buildTable("id", "name", "email:nullable");
        JsonNode data = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\", \"email\": null, \"extra\": null, \"age\": 30}");

        assertThat(CockroachDBStreamingChangeEventSource.nullFieldsWithoutColumn(data, table)).containsExactly("extra");
    }

    @Test
    public void shouldStillDetectChangesOfATableWithVirtualColumns() throws Exception {
        Table table = buildTable("id", "name", "email");
        Set<String> virtualColumns = Set.of("crdb_internal_name_shard_16");

        JsonNode added = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\", \"email\": \"a@b.com\", \"age\": 30}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(added, table, virtualColumns, Set.of())).isTrue();

        JsonNode dropped = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\"}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(dropped, table, virtualColumns, Set.of())).isTrue();

        JsonNode same = MAPPER.readTree("{\"id\": 1, \"name\": \"Alice\", \"email\": \"a@b.com\"}");
        assertThat(CockroachDBStreamingChangeEventSource.hasSchemaChanged(same, table, virtualColumns, Set.of())).isFalse();
    }

    // ---------------------------------------------------------------------------------------
    // An event that is older than the table definition (debezium/dbz#3256)
    // ---------------------------------------------------------------------------------------

    private static final String READ_AT = "1700000000000000000.0000000000";

    private static boolean isOlderThanDefinition(String payload, String readAt) throws Exception {
        return CockroachDBStreamingChangeEventSource.isOlderThanDefinition(MAPPER.readTree(payload), readAt == null ? null : new BigDecimal(readAt));
    }

    @Test
    public void shouldTakeAnEventForOlderThanTheDefinitionByItsUpdatedTimestamp() throws Exception {
        assertThat(isOlderThanDefinition("{\"source\": {\"ts_hlc\": \"1699999999999999999.0000000000\"}, \"ts_ns\": 1700000000000000001}", READ_AT)).isTrue();
        assertThat(isOlderThanDefinition("{\"source\": {\"ts_hlc\": \"" + READ_AT + "\"}, \"ts_ns\": 1700000000000000001}", READ_AT)).isTrue();
        assertThat(isOlderThanDefinition("{\"source\": {\"ts_hlc\": \"1700000000000000000.0000000001\"}, \"ts_ns\": 1}", READ_AT)).isFalse();
        // The updated timestamp counts, also when the changefeed processed the event long before.
        assertThat(isOlderThanDefinition("{\"source\": {\"ts_hlc\": \"1700000000000000001.0000000000\"}, \"ts_ns\": 1600000000000000000}", READ_AT)).isFalse();
    }

    @Test
    public void shouldTakeAnEventWithoutUpdatedTimestampForOlderByItsProcessingTime() throws Exception {
        final long margin = CockroachDBStreamingChangeEventSource.PROCESSING_TIME_MARGIN_NANOS;
        final long read = 1_700_000_000_000_000_000L;

        assertThat(isOlderThanDefinition("{\"source\": {\"job_id\": \"1\"}, \"ts_ns\": " + (read - margin) + "}", READ_AT)).isTrue();
        assertThat(isOlderThanDefinition("{\"source\": {\"job_id\": \"1\"}, \"ts_ns\": " + (read - margin + 1) + "}", READ_AT)).isFalse();
        assertThat(isOlderThanDefinition("{\"source\": {\"job_id\": \"1\"}, \"ts_ns\": " + (read + 1) + "}", READ_AT)).isFalse();
        // The MVCC timestamp of a row that a backfill emits is older than the columns of the row.
        assertThat(isOlderThanDefinition("{\"source\": {\"mvcc_timestamp\": \"1600000000000000000.0000000000\"}, \"ts_ns\": " + read + "}", READ_AT)).isFalse();
    }

    @Test
    public void shouldNotTakeAnEventForOlderWhenATimeIsMissing() throws Exception {
        final String old = "{\"source\": {\"ts_hlc\": \"1600000000000000000.0000000000\"}, \"ts_ns\": 1600000000000000000}";
        assertThat(isOlderThanDefinition(old, null)).isFalse();
        assertThat(isOlderThanDefinition("{\"source\": {\"job_id\": \"1\"}}", READ_AT)).isFalse();
        assertThat(isOlderThanDefinition("{\"source\": {\"ts_hlc\": \"2023-11-14 22:13:20\"}, \"ts_ns\": 1600000000000000000}", READ_AT)).isFalse();
        // A processing time that is no number of nanoseconds since 1970 says nothing.
        assertThat(isOlderThanDefinition("{\"ts_ns\": \"1600000000000000000\"}", READ_AT)).isFalse();
        assertThat(isOlderThanDefinition("{\"ts_ns\": 1600000000000}", READ_AT)).isFalse();
        assertThat(isOlderThanDefinition("{\"ts_ns\": 0}", READ_AT)).isFalse();
        assertThat(isOlderThanDefinition("{\"ts_ns\": -5}", READ_AT)).isFalse();
        assertThat(isOlderThanDefinition("{\"ts_ns\": 1.6E18}", READ_AT)).isFalse();
    }

    @Test
    public void shouldNameEveryDifferenceOfAnEventFromTheDefinition() throws Exception {
        Table table = buildTable("id", "name", "email:nullable", "z");

        CockroachDBStreamingChangeEventSource.Difference difference = CockroachDBStreamingChangeEventSource.differenceFrom(
                MAPPER.readTree("{\"id\": 1, \"name\": \"a\", \"x\": \"old\", \"y\": null, \"hidden\": null, \"v\": null}"),
                table, Set.of("v"), Set.of("hidden"));

        assertThat(difference.fields()).containsExactly("x", "y");
        assertThat(difference.columns()).containsExactly("z");
        assertThat(difference.toString()).isEqualTo("new field 'x' in event");
    }

    @Test
    public void shouldNameNoDifferenceOfAnEventThatFitsTheDefinition() throws Exception {
        Table table = buildTable("id", "name", "email:nullable");

        assertThat(CockroachDBStreamingChangeEventSource.differenceFrom(
                MAPPER.readTree("{\"id\": 1, \"name\": \"a\", \"v\": null}"), table, Set.of("v"), Set.of())).isNull();
        assertThat(CockroachDBStreamingChangeEventSource.differenceFrom(
                MAPPER.readTree("{\"id\": 1}"), table, Set.of(), Set.of()).toString())
                .isEqualTo("registered non-nullable column 'name' absent from event");
    }
}
