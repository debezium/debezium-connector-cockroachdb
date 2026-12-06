/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig.BinaryHandlingMode;
import io.debezium.relational.Column;
import io.debezium.relational.ColumnEditor;

/**
 * Unit tests for {@link CockroachDBDefaultValueConverter}.
 *
 * @author Virag Tripathi
 */
public class CockroachDBDefaultValueConverterTest {

    private final CockroachDBDefaultValueConverter converter = new CockroachDBDefaultValueConverter();

    @Test
    public void shouldStripCrdbTypeAnnotation() {
        assertThat(CockroachDBDefaultValueConverter.stripTypeAnnotation("0:::INT8")).isEqualTo("0");
        assertThat(CockroachDBDefaultValueConverter.stripTypeAnnotation("'PENDING':::STRING")).isEqualTo("'PENDING'");
        assertThat(CockroachDBDefaultValueConverter.stripTypeAnnotation("current_timestamp():::TIMESTAMPTZ"))
                .isEqualTo("current_timestamp()");
    }

    @Test
    public void shouldUnquoteSingleQuotedLiteral() {
        assertThat(CockroachDBDefaultValueConverter.unquote("'PENDING'")).isEqualTo("PENDING");
        assertThat(CockroachDBDefaultValueConverter.unquote("'it''s'")).isEqualTo("it's");
        assertThat(CockroachDBDefaultValueConverter.unquote("0")).isEqualTo("0");
    }

    @Test
    public void shouldDetectFunctionCall() {
        assertThat(CockroachDBDefaultValueConverter.isFunctionCall("current_timestamp()")).isTrue();
        assertThat(CockroachDBDefaultValueConverter.isFunctionCall("gen_random_uuid()")).isTrue();
        assertThat(CockroachDBDefaultValueConverter.isFunctionCall("0")).isFalse();
    }

    @Test
    public void shouldParseIntegerDefault() {
        Column col = column("INT8");
        Optional<Object> parsed = converter.parseDefaultValue(col, "0:::INT8");
        assertThat(parsed).isPresent().get().isInstanceOf(Long.class).isEqualTo(0L);
    }

    @Test
    public void shouldParseBooleanDefault() {
        Column col = column("BOOL");
        assertThat(converter.parseDefaultValue(col, "false")).contains(Boolean.FALSE);
        assertThat(converter.parseDefaultValue(col, "true")).contains(Boolean.TRUE);
    }

    @Test
    public void shouldParseStringDefault() {
        Column col = column("STRING");
        assertThat(converter.parseDefaultValue(col, "'PENDING':::STRING")).contains("PENDING");
    }

    @Test
    public void shouldParseDecimalDefaultAsString() {
        Column col = column("DECIMAL");
        assertThat(converter.parseDefaultValue(col, "1.50:::DECIMAL")).contains(new BigDecimal("1.50").toPlainString());
    }

    @Test
    public void shouldSkipFunctionDefault() {
        Column col = column("TIMESTAMPTZ");
        assertThat(converter.parseDefaultValue(col, "current_timestamp():::TIMESTAMPTZ")).isEmpty();
    }

    @Test
    public void shouldSkipNullDefault() {
        Column col = column("INT8");
        assertThat(converter.parseDefaultValue(col, null)).isEmpty();
        assertThat(converter.parseDefaultValue(col, "NULL")).isEmpty();
        assertThat(converter.parseDefaultValue(col, "NULL:::INT8")).isEmpty();
    }

    @Test
    public void shouldParseDateAsEpochDays() {
        Column col = column("DATE");
        Optional<Object> parsed = converter.parseDefaultValue(col, "'2024-01-01':::DATE");
        assertThat(parsed).isPresent().get().isInstanceOf(Integer.class);
    }

    @Test
    public void shouldParseTimestampDefaultAsMicros() {
        // CockroachDB writes the literal with a space separator; it maps to MicroTimestamp (long).
        Column col = column("TIMESTAMP");
        Optional<Object> parsed = converter.parseDefaultValue(col, "'2026-01-01 12:00:00':::TIMESTAMP");
        assertThat(parsed).isPresent().get().isInstanceOf(Long.class);
    }

    @Test
    public void shouldParseTimestamptzDefaultAsOffsetQualifiedString() {
        // The default must match the ZonedTimestamp (string) schema, with the hour-only offset widened.
        Column col = column("TIMESTAMPTZ");
        Optional<Object> parsed = converter.parseDefaultValue(col, "'2026-01-01 10:00:00+00':::TIMESTAMPTZ");
        assertThat(parsed).isPresent().get().isInstanceOf(String.class).isEqualTo("2026-01-01T10:00:00Z");
    }

    // ---------------------------------------------------------------------------------------
    // Time zone of a TIMESTAMPTZ default (debezium/dbz#3252). CockroachDB writes the
    // default in the time zone of the session, and the session of the connector has the time
    // zone of the JVM. The texts are the ones of CockroachDB v25.4 for the same default in
    // sessions with the time zones UTC, America/New_York and Asia/Kolkata.
    // ---------------------------------------------------------------------------------------

    @Test
    public void shouldParseTimestamptzDefaultInUtcWhateverTheTimeZoneOfTheSession() {
        Column col = column("TIMESTAMPTZ");
        // DEFAULT '2026-07-01 10:00:00.123456+00'
        assertThat(converter.parseDefaultValue(col, "'2026-07-01 10:00:00.123456+00':::TIMESTAMPTZ")).contains("2026-07-01T10:00:00.123456Z");
        assertThat(converter.parseDefaultValue(col, "'2026-07-01 06:00:00.123456-04':::TIMESTAMPTZ")).contains("2026-07-01T10:00:00.123456Z");
        assertThat(converter.parseDefaultValue(col, "'2026-07-01 15:30:00.123456+05:30':::TIMESTAMPTZ")).contains("2026-07-01T10:00:00.123456Z");
        // DEFAULT '1800-01-01 12:00:00+00': the offset of a time before the time zones has seconds.
        assertThat(converter.parseDefaultValue(col, "'1800-01-01 12:00:00+00':::TIMESTAMPTZ")).contains("1800-01-01T12:00:00Z");
        assertThat(converter.parseDefaultValue(col, "'1800-01-01 07:03:58-04:56:02':::TIMESTAMPTZ")).contains("1800-01-01T12:00:00Z");
        assertThat(converter.parseDefaultValue(col, "'1800-01-01 17:53:28+05:53:28':::TIMESTAMPTZ")).contains("1800-01-01T12:00:00Z");
    }

    @Test
    public void shouldParseTimeDefaultAsMicrosSinceMidnight() {
        // TIME maps to MicroTime (long), not a string. 12:34:56 = 45296s.
        Column col = column("TIME");
        Optional<Object> parsed = converter.parseDefaultValue(col, "'12:34:56':::TIME");
        assertThat(parsed).isPresent().get().isInstanceOf(Long.class).isEqualTo(45_296_000_000L);
    }

    @Test
    public void shouldParseTimetzDefaultAsOffsetQualifiedString() {
        // TIMETZ maps to ZonedTime (string); the hour-only "+02" offset is widened to "+02:00".
        Column col = column("TIMETZ");
        Optional<Object> parsed = converter.parseDefaultValue(col, "'12:34:56+02':::TIMETZ");
        assertThat(parsed).isPresent().get().isInstanceOf(String.class).isEqualTo("12:34:56+02:00");
    }

    @Test
    public void shouldReturnEmptyForUnknownType() {
        Column col = column("WIDGET");
        assertThat(converter.parseDefaultValue(col, "'foo'")).isEmpty();
    }

    @Test
    public void shouldParseVectorLiteral() {
        List<Double> parsed = CockroachDBDefaultValueConverter.parseVector("[1.0, 2.0, 3.5]");
        assertThat(parsed).containsExactly(1.0, 2.0, 3.5);
    }

    @Test
    public void shouldParseVectorDefault() {
        Column col = column("VECTOR");
        Optional<Object> parsed = converter.parseDefaultValue(col, "'[1.0,2.0,3.0]':::VECTOR");
        assertThat(parsed).isPresent().get().isInstanceOf(List.class);
        @SuppressWarnings("unchecked")
        List<Double> values = (List<Double>) parsed.get();
        assertThat(values).containsExactly(1.0, 2.0, 3.0);
    }

    @Test
    public void shouldParseArrayDefaultAsRawLiteral() {
        Column col = column("STRING[]");
        Optional<Object> parsed = converter.parseDefaultValue(col, "ARRAY['a','b']:::STRING[]");
        assertThat(parsed).isPresent();
    }

    // ---------------------------------------------------------------------------------------
    // Default of a BYTES column (debezium/dbz#3249): CockroachDB reports it as a hex
    // literal. The default in the schema is that value in the form in which the connector emits
    // the values of the column, which binary.handling.mode decides.
    // ---------------------------------------------------------------------------------------

    @Test
    public void shouldParseBytesDefaultAsTheBytesOfTheHexLiteral() {
        for (String typeName : List.of("BYTES", "BYTEA", "BLOB")) {
            Optional<Object> parsed = converter.parseDefaultValue(column(typeName), "'\\x0102ff':::BYTES");
            assertThat(parsed).as(typeName).isPresent().get().isInstanceOf(ByteBuffer.class);
            assertThat(((ByteBuffer) parsed.get()).array()).as(typeName).containsExactly(0x01, 0x02, 0xff);
        }
    }

    @Test
    public void shouldParseEmptyBytesDefault() {
        Optional<Object> parsed = converter.parseDefaultValue(column("BYTES"), "'\\x':::BYTES");
        assertThat(parsed).isPresent().get().isInstanceOf(ByteBuffer.class);
        assertThat(((ByteBuffer) parsed.get()).array()).isEmpty();
    }

    @Test
    public void shouldParseBytesDefaultAsTextWhenBinaryValuesAreEmittedAsText() {
        Column col = column("BYTES");
        assertThat(converterFor(BinaryHandlingMode.BASE64).parseDefaultValue(col, "'\\x0102ff':::BYTES")).contains("AQL/");
        assertThat(converterFor(BinaryHandlingMode.BASE64_URL_SAFE).parseDefaultValue(col, "'\\x0102ff':::BYTES")).contains("AQL_");
        assertThat(converterFor(BinaryHandlingMode.HEX).parseDefaultValue(col, "'\\x0102ff':::BYTES")).contains("0102ff");
    }

    @Test
    public void shouldSkipBytesDefaultThatIsNoHexLiteral() {
        Column col = column("BYTES");
        assertThat(converter.parseDefaultValue(col, "'abc'")).isEmpty();
        assertThat(converter.parseDefaultValue(col, "'\\x012':::BYTES")).isEmpty();
        assertThat(converter.parseDefaultValue(col, "'\\xzz':::BYTES")).isEmpty();
        assertThat(converter.parseDefaultValue(col, "gen_random_bytes(4)")).isEmpty();
    }

    private static CockroachDBDefaultValueConverter converterFor(BinaryHandlingMode mode) {
        return new CockroachDBDefaultValueConverter(new CockroachDBValueConverterProvider(mode));
    }

    private static Column column(String typeName) {
        ColumnEditor editor = Column.editor().name("c").type(typeName);
        return editor.create();
    }

    // ---------------------------------------------------------------------------------------
    // Defaults at the edges of the temporal types (debezium/dbz#3253). CockroachDB
    // reports the default as the SQL literal: infinity as "infinity" for every type, and a year
    // before the common era with the suffix BC.
    // ---------------------------------------------------------------------------------------

    @Test
    public void shouldParseInfiniteDefaults() {
        assertThat(converter.parseDefaultValue(column("DATE"), "'infinity':::DATE")).contains(2146033979);
        assertThat(converter.parseDefaultValue(column("DATE"), "'-infinity':::DATE")).contains(-2147472691);
        assertThat(converter.parseDefaultValue(column("TIMESTAMP"), "'infinity':::TIMESTAMP")).contains(Long.MAX_VALUE);
        assertThat(converter.parseDefaultValue(column("TIMESTAMP"), "'-infinity':::TIMESTAMP")).contains(Long.MIN_VALUE);
        assertThat(converter.parseDefaultValue(column("TIMESTAMPTZ"), "'infinity':::TIMESTAMPTZ")).contains("infinity");
        assertThat(converter.parseDefaultValue(column("TIMESTAMPTZ"), "'-infinity':::TIMESTAMPTZ")).contains("-infinity");
    }

    @Test
    public void shouldParseDefaultsBeforeTheCommonEra() {
        assertThat(converter.parseDefaultValue(column("DATE"), "'0044-03-15 BC':::DATE")).contains((int) LocalDate.of(-43, 3, 15).toEpochDay());
        assertThat(converter.parseDefaultValue(column("TIMESTAMP"), "'0044-03-15 12:00:00 BC':::TIMESTAMP")).contains(-63517780800000000L);
        assertThat(converter.parseDefaultValue(column("TIMESTAMPTZ"), "'0044-03-15 12:00:00+00 BC':::TIMESTAMPTZ")).contains("-0043-03-15T12:00:00Z");
        // The same default in a session with the time zone America/New_York.
        assertThat(converter.parseDefaultValue(column("TIMESTAMPTZ"), "'0044-03-15 07:03:58-04:56:02 BC':::TIMESTAMPTZ"))
                .contains("-0043-03-15T12:00:00Z");
    }

    @Test
    public void shouldParseDefaultsOfAYearWithMoreThanFourDigits() {
        assertThat(converter.parseDefaultValue(column("DATE"), "'10000-01-01':::DATE")).contains((int) LocalDate.of(10000, 1, 1).toEpochDay());
        assertThat(converter.parseDefaultValue(column("TIMESTAMP"), "'10000-01-01 00:00:00':::TIMESTAMP")).contains(253402300800000000L);
        assertThat(converter.parseDefaultValue(column("TIMESTAMPTZ"), "'10000-01-01 00:00:00+00':::TIMESTAMPTZ")).contains("+10000-01-01T00:00:00Z");
        // The same default in a session with the time zone America/New_York, where it is in the year 9999.
        assertThat(converter.parseDefaultValue(column("TIMESTAMPTZ"), "'9999-12-31 19:00:00-05':::TIMESTAMPTZ")).contains("+10000-01-01T00:00:00Z");
        // The latest TIMESTAMPTZ in a session with the time zone Asia/Kolkata, where it is in the year after.
        assertThat(converter.parseDefaultValue(column("TIMESTAMPTZ"), "'294277-01-01 05:29:59.999999+05:30':::TIMESTAMPTZ"))
                .contains("+294276-12-31T23:59:59.999999Z");
    }

    @Test
    public void shouldParseTheEndOfTheDayAsADefault() {
        assertThat(converter.parseDefaultValue(column("TIME"), "'24:00:00':::TIME")).contains(86_400_000_000L);
        assertThat(converter.parseDefaultValue(column("TIMETZ"), "'24:00:00+00':::TIMETZ")).contains("24:00:00Z");
    }
}
