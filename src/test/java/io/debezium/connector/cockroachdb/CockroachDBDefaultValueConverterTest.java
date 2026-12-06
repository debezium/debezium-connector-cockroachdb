/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.Types;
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
        assertThat(converter.parseDefaultValue(column("TIMESTAMPTZ"), "'infinity':::TIMESTAMPTZ")).contains("infinity");
        assertThat(converter.parseDefaultValue(column("TIMESTAMPTZ"), "'-infinity':::TIMESTAMPTZ")).contains("-infinity");
    }

    // The Debezium JDBC sink writes the default of a field into the definition of the column that it creates.
    // It fails at an infinite DATE or TIMESTAMP default and at a default in a year of more than four digits,
    // and it loses the era of a DATE default before the common era. Such a column has no default in the schema.

    @Test
    public void shouldLeaveOutInfiniteDateAndTimestampDefaults() {
        assertThat(converter.parseDefaultValue(column("DATE"), "'infinity':::DATE")).isEmpty();
        assertThat(converter.parseDefaultValue(column("DATE"), "'-infinity':::DATE")).isEmpty();
        assertThat(converter.parseDefaultValue(column("TIMESTAMP"), "'infinity':::TIMESTAMP")).isEmpty();
        assertThat(converter.parseDefaultValue(column("TIMESTAMP"), "'-infinity':::TIMESTAMP")).isEmpty();
    }

    @Test
    public void shouldParseDefaultsBeforeTheCommonEra() {
        // The sink would write this DATE default without its era.
        assertThat(converter.parseDefaultValue(column("DATE"), "'0044-03-15 BC':::DATE")).isEmpty();
        assertThat(converter.parseDefaultValue(column("DATE"), "'0001-01-01':::DATE")).contains((int) LocalDate.of(1, 1, 1).toEpochDay());
        assertThat(converter.parseDefaultValue(column("TIMESTAMP"), "'0044-03-15 12:00:00 BC':::TIMESTAMP")).contains(-63517780800000000L);
        assertThat(converter.parseDefaultValue(column("TIMESTAMPTZ"), "'0044-03-15 12:00:00+00 BC':::TIMESTAMPTZ")).contains("-0043-03-15T12:00:00Z");
        // The same default in a session with the time zone America/New_York.
        assertThat(converter.parseDefaultValue(column("TIMESTAMPTZ"), "'0044-03-15 07:03:58-04:56:02 BC':::TIMESTAMPTZ"))
                .contains("-0043-03-15T12:00:00Z");
    }

    @Test
    public void shouldLeaveOutDefaultsOfAYearWithMoreThanFourDigits() {
        assertThat(converter.parseDefaultValue(column("DATE"), "'10000-01-01':::DATE")).isEmpty();
        assertThat(converter.parseDefaultValue(column("TIMESTAMP"), "'10000-01-01 00:00:00':::TIMESTAMP")).isEmpty();
        assertThat(converter.parseDefaultValue(column("TIMESTAMPTZ"), "'10000-01-01 00:00:00+00':::TIMESTAMPTZ")).isEmpty();
        // The same default in a session with the time zone America/New_York, where it is in the year 9999.
        assertThat(converter.parseDefaultValue(column("TIMESTAMPTZ"), "'9999-12-31 19:00:00-05':::TIMESTAMPTZ")).isEmpty();
        // The latest TIMESTAMPTZ in a session with the time zone Asia/Kolkata, where it is in the year after.
        assertThat(converter.parseDefaultValue(column("TIMESTAMPTZ"), "'294277-01-01 05:29:59.999999+05:30':::TIMESTAMPTZ")).isEmpty();
    }

    @Test
    public void shouldParseDefaultsAtTheEndOfTheYear9999() {
        assertThat(converter.parseDefaultValue(column("DATE"), "'9999-12-31':::DATE")).contains((int) LocalDate.of(9999, 12, 31).toEpochDay());
        assertThat(converter.parseDefaultValue(column("TIMESTAMP"), "'9999-12-31 23:59:59.999999':::TIMESTAMP")).contains(253402300799999999L);
        assertThat(converter.parseDefaultValue(column("TIMESTAMPTZ"), "'9999-12-31 23:59:59.999999+00':::TIMESTAMPTZ"))
                .contains("9999-12-31T23:59:59.999999Z");
    }

    @Test
    public void shouldParseTheEndOfTheDayAsADefault() {
        assertThat(converter.parseDefaultValue(column("TIME"), "'24:00:00':::TIME")).contains(86_400_000_000L);
        assertThat(converter.parseDefaultValue(column("TIMETZ"), "'24:00:00+00':::TIMETZ")).contains("24:00:00Z");
    }

    // ---------------------------------------------------------------------------------------
    // Defaults in the form of the values (debezium/dbz#3257). The texts are the
    // ones that the PostgreSQL JDBC driver returns as COLUMN_DEF for CockroachDB v25.4, with the type
    // names and the JDBC types of the same columns. Each expected default is the value that an event
    // of the column carries.
    // ---------------------------------------------------------------------------------------

    @Test
    public void shouldParseStringDefaultThatCockroachDBWritesWithEscapes() {
        Column col = column("text", Types.VARCHAR);
        // CockroachDB writes every character that is not printable ASCII as an escape.
        assertThat(converter.parseDefaultValue(col, "e'caf\\u00E9'::STRING")).contains("caf\u00e9");
        assertThat(converter.parseDefaultValue(col, "e'\\U000065E5\\U0000672C'::STRING")).contains("\u65e5\u672c");
        assertThat(converter.parseDefaultValue(col, "e'\\U0001F600'::STRING")).contains("\ud83d\ude00");
        assertThat(converter.parseDefaultValue(col, "e'a\\u00A0b'::STRING")).contains("a\u00a0b");
        assertThat(converter.parseDefaultValue(col, "e'\\u0085'::STRING")).contains("\u0085");
        assertThat(converter.parseDefaultValue(col, "e'it\\'s'::STRING")).contains("it's");
        assertThat(converter.parseDefaultValue(col, "e'back\\\\slash'::STRING")).contains("back\\slash");
        assertThat(converter.parseDefaultValue(col, "e'tab\\there'::STRING")).contains("tab\there");
        assertThat(converter.parseDefaultValue(col, "e'line\\nfeed'::STRING")).contains("line\nfeed");
        assertThat(converter.parseDefaultValue(col, "e'car\\rret'::STRING")).contains("car\rret");
        assertThat(converter.parseDefaultValue(col, "e'\\b'::STRING")).contains("\b");
        assertThat(converter.parseDefaultValue(col, "e'\\f'::STRING")).contains("\f");
        assertThat(converter.parseDefaultValue(col, "e'\\x07'::STRING")).contains(String.valueOf((char) 0x07));
        assertThat(converter.parseDefaultValue(col, "e'\\x0b'::STRING")).contains(String.valueOf((char) 0x0b));
        assertThat(converter.parseDefaultValue(col, "e'\\x01'::STRING")).contains(String.valueOf((char) 0x01));
        assertThat(converter.parseDefaultValue(col, "e'\\x1f'::STRING")).contains(String.valueOf((char) 0x1f));
        assertThat(converter.parseDefaultValue(col, "e'\\x7f'::STRING")).contains(String.valueOf((char) 0x7f));
        // A quote, characters that are not ASCII, double quotes and a backslash in one default.
        assertThat(converter.parseDefaultValue(col, "e'l\\'\\u00E9t\\u00E9 \"x\" \\\\ y'::STRING")).contains("l'\u00e9t\u00e9 \"x\" \\ y");
        // Defaults whose value looks like a literal of another form.
        assertThat(converter.parseDefaultValue(col, "e'e\\'x\\''::STRING")).contains("e'x'");
        assertThat(converter.parseDefaultValue(col, "e'B\\'101\\''::STRING")).contains("B'101'");
        assertThat(converter.parseDefaultValue(column("varchar", Types.VARCHAR), "e'Zo\\u00EB'::STRING")).contains("Zo\u00eb");
    }

    @Test
    public void shouldKeepStringDefaultThatCockroachDBWritesWithoutEscapes() {
        Column col = column("text", Types.VARCHAR);
        assertThat(converter.parseDefaultValue(col, "'plain'::STRING")).contains("plain");
        assertThat(converter.parseDefaultValue(col, "''::STRING")).contains("");
        assertThat(converter.parseDefaultValue(col, "'say \"hi\"'::STRING")).contains("say \"hi\"");
        assertThat(converter.parseDefaultValue(col, "' lead and trail '::STRING")).contains(" lead and trail ");
        // A value that looks like a part of an expression is the value all the same.
        assertThat(converter.parseDefaultValue(col, "'a:::STRING'::STRING")).contains("a:::STRING");
        assertThat(converter.parseDefaultValue(col, "'a::INT8'::STRING")).contains("a::INT8");
        assertThat(converter.parseDefaultValue(col, "'x COLLATE en'::STRING")).contains("x COLLATE en");
        assertThat(converter.parseDefaultValue(col, "'(x)'::STRING")).contains("(x)");
        assertThat(converter.parseDefaultValue(col, "'now()'::STRING")).contains("now()");
        assertThat(converter.parseDefaultValue(col, "'NULL'::STRING")).contains("NULL");
        assertThat(converter.parseDefaultValue(column("name", Types.VARCHAR), "'nm'::STRING")).contains("nm");
        assertThat(converter.parseDefaultValue(column("char", Types.CHAR), "'c'::STRING")).contains("c");
    }

    @Test
    public void shouldParseDefaultOfACollatedString() {
        assertThat(converter.parseDefaultValue(column("text", Types.VARCHAR), "'x' COLLATE en")).contains("x");
        assertThat(converter.parseDefaultValue(column("text", Types.VARCHAR), "e'Zo\\u00EB' COLLATE de")).contains("Zo\u00eb");
        assertThat(converter.parseDefaultValue(column("text", Types.VARCHAR), "'q' COLLATE en_US_u_ks_level2")).contains("q");
        assertThat(converter.parseDefaultValue(column("varchar", Types.VARCHAR), "e'it\\'s' COLLATE en_US")).contains("it's");
        assertThat(converter.parseDefaultValue(column("bpchar", Types.CHAR), "'ab' COLLATE en")).contains("ab");
    }

    @Test
    public void shouldParseDefaultOfACharColumn() {
        // CHAR(n) has the type name bpchar. CockroachDB does not pad the value of an event.
        Column col = column("bpchar", Types.CHAR);
        assertThat(converter.parseDefaultValue(col, "'ab'::STRING")).contains("ab");
        assertThat(converter.parseDefaultValue(col, "'x'::STRING")).contains("x");
        assertThat(converter.parseDefaultValue(col, "e'\\u00E9'::STRING")).contains("\u00e9");
    }

    @Test
    public void shouldParseDefaultOfACaseInsensitiveString() {
        // CITEXT is a string with a collation, and the driver reports its column as OTHER.
        Column col = column("citext", Types.OTHER);
        assertThat(converter.parseDefaultValue(col, "'Abc' COLLATE und_u_ks_level2")).contains("Abc");
        assertThat(converter.parseDefaultValue(col, "e'Zo\\u00EB' COLLATE und_u_ks_level2")).contains("Zo\u00eb");
    }

    @Test
    public void shouldReadTheOtherEscapesThatCockroachDBAccepts() {
        // CockroachDB does not write these forms, and reads them in a statement.
        Column col = column("text", Types.VARCHAR);
        assertThat(converter.parseDefaultValue(col, "e'\\a\\v'::STRING")).contains(String.valueOf(new char[]{ 0x07, 0x0b }));
        assertThat(converter.parseDefaultValue(col, "e'\\101\\x42'::STRING")).contains("AB");
        assertThat(converter.parseDefaultValue(col, "e'caf\\xc3\\xa9'::STRING")).contains("caf\u00e9");
        assertThat(converter.parseDefaultValue(col, "E'it''s'::STRING")).contains("it's");
        assertThat(converter.parseDefaultValue(col, "'it''s':::STRING")).contains("it's");
        // Bytes that are no text.
        assertThat(converter.parseDefaultValue(col, "e'\\xc3'::STRING")).isEmpty();
    }

    @Test
    public void shouldParseDefaultOfAnEnumColumn() {
        // The type name of an enum column is the name of its type, and the driver reports the column as VARCHAR.
        assertThat(converter.parseDefaultValue(column("dflt_mood", Types.VARCHAR), "'ok'::public.dflt_mood")).contains("ok");
        assertThat(converter.parseDefaultValue(column("dflt_mood", Types.VARCHAR), "e'it\\'s'::public.dflt_mood")).contains("it's");
        assertThat(converter.parseDefaultValue(column("dflt_mood", Types.VARCHAR), "e'caf\\u00E9'::public.dflt_mood")).contains("caf\u00e9");
        assertThat(converter.parseDefaultValue(column("Dflt Mood", Types.VARCHAR), "'ok'::public.\"Dflt Mood\"")).contains("ok");
        assertThat(converter.parseDefaultValue(column("\"dflt_sch\".\"mood\"", Types.VARCHAR), "'no'::dflt_sch.mood")).contains("no");
    }

    @Test
    public void shouldLeaveOutTheDefaultOfATypeThatTheConnectorDoesNotKnow() {
        // No enum: the driver does not report the column as VARCHAR.
        assertThat(converter.parseDefaultValue(column("widget", Types.OTHER), "'foo'::WIDGET")).isEmpty();
        assertThat(converter.parseDefaultValue(column("oid", Types.BIGINT), "'system.public.statement_statistics'::REGCLASS")).isEmpty();
        // An array stays without a default.
        assertThat(converter.parseDefaultValue(column("_int8", Types.ARRAY), "'{1,2}'::INT8[]")).isEmpty();
        assertThat(converter.parseDefaultValue(column("_text", Types.ARRAY), "'{a,b}'::STRING[]")).isEmpty();
    }

    @Test
    public void shouldParseBitStringDefault() {
        assertThat(converter.parseDefaultValue(column("bit", Types.BIT), "B'1010'")).contains("1010");
        assertThat(converter.parseDefaultValue(column("bit", Types.BIT), "B'1'")).contains("1");
        assertThat(converter.parseDefaultValue(column("varbit", Types.OTHER), "B'101'")).contains("101");
        assertThat(converter.parseDefaultValue(column("varbit", Types.OTHER), "B''")).contains("");
    }

    @Test
    public void shouldParseDecimalDefaultInTheScaleOfTheColumn() {
        Column twoDigits = decimalColumn(10, 2);
        assertThat(converter.parseDefaultValue(twoDigits, "1.5")).contains("1.50");
        assertThat(converter.parseDefaultValue(twoDigits, "100")).contains("100.00");
        assertThat(converter.parseDefaultValue(twoDigits, "0")).contains("0.00");
        assertThat(converter.parseDefaultValue(twoDigits, "2.5")).contains("2.50");
        // CockroachDB rounds a default with more digits than the scale away from zero when it stores it.
        assertThat(converter.parseDefaultValue(twoDigits, "1.555")).contains("1.56");
        assertThat(converter.parseDefaultValue(twoDigits, "1.545")).contains("1.55");
        assertThat(converter.parseDefaultValue(twoDigits, "-1.555")).contains("-1.56");
        assertThat(converter.parseDefaultValue(twoDigits, "-1.545")).contains("-1.55");
        assertThat(converter.parseDefaultValue(twoDigits, "1.005")).contains("1.01");
        assertThat(converter.parseDefaultValue(twoDigits, "-0.001")).contains("0.00");
        assertThat(converter.parseDefaultValue(twoDigits, "12345678.999")).contains("12345679.00");
        assertThat(converter.parseDefaultValue(decimalColumn(10, 0), "5")).contains("5");
        assertThat(converter.parseDefaultValue(decimalColumn(10, 0), "2.5")).contains("3");
        assertThat(converter.parseDefaultValue(decimalColumn(10, 0), "3.5")).contains("4");
        assertThat(converter.parseDefaultValue(decimalColumn(5, 0), "12345")).contains("12345");
        assertThat(converter.parseDefaultValue(decimalColumn(40, 2), "1E+30")).contains("1000000000000000000000000000000.00");
        assertThat(converter.parseDefaultValue(decimalColumn(20, 10), "1E-7")).contains("0.0000001000");
    }

    @Test
    public void shouldKeepDecimalDefaultOfAColumnWithoutScale() {
        Column col = column("numeric", Types.NUMERIC);
        assertThat(converter.parseDefaultValue(col, "1.50")).contains("1.50");
        assertThat(converter.parseDefaultValue(col, "1E+30")).contains("1000000000000000000000000000000");
        assertThat(converter.parseDefaultValue(col, "1E-7")).contains("0.0000001");
        assertThat(converter.parseDefaultValue(col, "-5.5")).contains("-5.5");
    }

    @Test
    public void shouldParseDecimalDefaultThatIsNoNumber() {
        Column col = column("numeric", Types.NUMERIC);
        assertThat(converter.parseDefaultValue(col, "NaN")).contains("NaN");
        assertThat(converter.parseDefaultValue(col, "Infinity")).contains("Infinity");
        assertThat(converter.parseDefaultValue(col, "-Infinity")).contains("-Infinity");
        assertThat(converter.parseDefaultValue(decimalColumn(10, 2), "NaN")).contains("NaN");
        // The form of information_schema.columns, with quotes and a type.
        assertThat(converter.parseDefaultValue(col, "'NaN':::DECIMAL")).contains("NaN");
        assertThat(converter.parseDefaultValue(col, "'-Infinity':::DECIMAL")).contains("-Infinity");
    }

    @Test
    public void shouldLeaveOutInfiniteAndNaNFloatDefault() {
        // The Debezium JDBC sink fails when it writes an infinite or NaN default into the definition of a column.
        Column float8 = column("float8", Types.DOUBLE);
        assertThat(converter.parseDefaultValue(float8, "+Inf")).isEmpty();
        assertThat(converter.parseDefaultValue(float8, "-Inf")).isEmpty();
        assertThat(converter.parseDefaultValue(float8, "NaN")).isEmpty();
        assertThat(converter.parseDefaultValue(float8, "-1.5")).contains(-1.5d);
        assertThat(converter.parseDefaultValue(float8, "1e+300")).contains(1e300d);
        Column float4 = column("float4", Types.REAL);
        assertThat(converter.parseDefaultValue(float4, "+Inf")).isEmpty();
        assertThat(converter.parseDefaultValue(float4, "-Inf")).isEmpty();
        assertThat(converter.parseDefaultValue(float4, "NaN")).isEmpty();
        // A default that a FLOAT4 cannot hold is infinite in the row.
        assertThat(converter.parseDefaultValue(float4, "1e+39")).isEmpty();
        assertThat(converter.parseDefaultValue(float4, "0.1")).contains(0.1f);
    }

    @Test
    public void shouldParseJsonDefaultThatCockroachDBWritesWithEscapes() {
        Column col = column("jsonb", Types.OTHER);
        assertThat(converter.parseDefaultValue(col, "e'{\"bs\": \"a\\\\\\\\b\", \"name\": \"Zo\\u00EB\", \"q\": \"it\\'s\"}'::JSONB"))
                .contains("{\"bs\": \"a\\\\b\", \"name\": \"Zo\u00eb\", \"q\": \"it's\"}");
        assertThat(converter.parseDefaultValue(col, "'{\"a\": 1, \"b\": [1, 2], \"n\": null}'::JSONB")).contains("{\"a\": 1, \"b\": [1, 2], \"n\": null}");
        assertThat(converter.parseDefaultValue(col, "'\"abc\"'::JSONB")).contains("\"abc\"");
        assertThat(converter.parseDefaultValue(col, "'1.50'::JSONB")).contains("1.50");
    }

    @Test
    public void shouldLeaveOutTheDefaultOfASpatialColumn() {
        // CockroachDB writes the default as EWKB in hex, and an event carries GeoJSON.
        assertThat(converter.parseDefaultValue(column("geography", Types.OTHER), "'0101000020E610000000000000008052C09A99999999594440'::GEOGRAPHY")).isEmpty();
        assertThat(converter.parseDefaultValue(column("geometry", Types.OTHER), "'0101000000000000000000F03F0000000000000040'::GEOMETRY")).isEmpty();
    }

    @Test
    public void shouldLeaveOutADefaultThatIsNoLiteral() {
        assertThat(converter.parseDefaultValue(column("bigserial", Types.BIGINT), "nextval('public.dflt_seq'::REGCLASS)")).isEmpty();
        assertThat(converter.parseDefaultValue(column("uuid", Types.OTHER), "gen_random_uuid()")).isEmpty();
        assertThat(converter.parseDefaultValue(column("timestamptz", Types.TIMESTAMP), "now()")).isEmpty();
        assertThat(converter.parseDefaultValue(column("timestamptz", Types.TIMESTAMP), "current_timestamp()")).isEmpty();
        assertThat(converter.parseDefaultValue(column("date", Types.DATE), "current_date()")).isEmpty();
        assertThat(converter.parseDefaultValue(column("text", Types.VARCHAR), "current_user()")).isEmpty();
        assertThat(converter.parseDefaultValue(column("int8", Types.BIGINT), "unique_rowid()")).isEmpty();
        // A literal that is a part of an expression is no value that the connector can tell.
        assertThat(converter.parseDefaultValue(column("text", Types.VARCHAR), "'a' || 'b'")).isEmpty();
        assertThat(converter.parseDefaultValue(column("text", Types.VARCHAR), "'a'::STRING || now()::STRING")).isEmpty();
        assertThat(converter.parseDefaultValue(column("text", Types.VARCHAR), "'no end")).isEmpty();
        assertThat(converter.parseDefaultValue(column("text", Types.VARCHAR), "e'\\u00'::STRING")).isEmpty();
        assertThat(converter.parseDefaultValue(column("bit", Types.BIT), "B'12'")).isEmpty();
        assertThat(converter.parseDefaultValue(column("bit", Types.BIT), "B'10''1'")).isEmpty();
        assertThat(converter.parseDefaultValue(column("text", Types.VARCHAR), "B'101'")).isEmpty();
    }

    @Test
    public void shouldKeepDefaultsWithTheCastOfTwoColons() {
        assertThat(converter.parseDefaultValue(column("timestamp", Types.TIMESTAMP), "'2026-06-08 11:01:45'::TIMESTAMP")).contains(1780916505000000L);
        assertThat(converter.parseDefaultValue(column("timestamptz", Types.TIMESTAMP), "'2026-06-08 05:01:45.883-04'::TIMESTAMPTZ"))
                .contains("2026-06-08T09:01:45.883Z");
        assertThat(converter.parseDefaultValue(column("time", Types.TIME), "'11:01:45.883'::TIME")).contains(39705883000L);
        assertThat(converter.parseDefaultValue(column("timetz", Types.TIME), "'11:01:45.883+02'::TIMETZ")).contains("11:01:45.883+02:00");
        assertThat(converter.parseDefaultValue(column("date", Types.DATE), "'2026-06-08'::DATE")).contains(20612);
        assertThat(converter.parseDefaultValue(column("uuid", Types.OTHER), "'f47ac10b-58cc-4372-a567-0e02b2c3d479'::UUID"))
                .contains("f47ac10b-58cc-4372-a567-0e02b2c3d479");
        assertThat(converter.parseDefaultValue(column("inet", Types.OTHER), "'10.0.0.1/24'::INET")).contains("10.0.0.1/24");
        assertThat(converter.parseDefaultValue(column("interval", Types.OTHER), "'1 year 2 mons 3 days 04:05:06.789'::INTERVAL"))
                .contains("1 year 2 mons 3 days 04:05:06.789");
        assertThat(converter.parseDefaultValue(column("bool", Types.BIT), "true")).contains(Boolean.TRUE);
        assertThat(converter.parseDefaultValue(column("int8", Types.BIGINT), "-5")).contains(-5L);
        assertThat(converter.parseDefaultValue(column("int4", Types.INTEGER), "-5")).contains(-5);
        assertThat(converter.parseDefaultValue(column("int2", Types.SMALLINT), "7")).contains((short) 7);
        Optional<Object> bytes = converter.parseDefaultValue(column("bytea", Types.BINARY), "'\\x01ff'::BYTES");
        assertThat(bytes).isPresent().get().isInstanceOf(ByteBuffer.class);
        assertThat(((ByteBuffer) bytes.get()).array()).containsExactly(0x01, 0xff);
    }

    private static Column column(String typeName, int jdbcType) {
        return Column.editor().name("c").type(typeName).jdbcType(jdbcType).create();
    }

    private static Column decimalColumn(int precision, int scale) {
        return Column.editor().name("c").type("numeric").jdbcType(Types.NUMERIC).length(precision).scale(scale).create();
    }
}
