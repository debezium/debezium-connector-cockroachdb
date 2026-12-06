/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.relational.Column;
import io.debezium.relational.DefaultValueConverter;

/**
 * Parses CockroachDB column default value expressions returned by JDBC metadata
 * into typed Java objects suitable for Kafka Connect schema defaults.
 *
 * <p>CockroachDB annotates default expressions with a CRDB-specific {@code :::TYPE}
 * suffix (for example {@code 'PENDING':::STRING}, {@code 0:::INT8},
 * {@code current_timestamp():::TIMESTAMPTZ}). This converter strips the annotation,
 * unwraps single-quoted string literals, and parses scalar values to the Java type
 * that matches the column's logical type. Function-generated defaults
 * ({@code current_timestamp()}, {@code gen_random_uuid()}, {@code now()},
 * {@code unique_rowid()}, etc.) are reported as empty so the database computes them
 * at insert time.</p>
 *
 * <p>The default in the schema is the value that an event of the column carries. The text that
 * the JDBC driver returns for a default is a constant of SQL, which is not always that value:
 * CockroachDB writes a string with a quote, a backslash or a character that is not printable ASCII
 * as an escape string ({@code e'it\'s'}, with a Unicode escape for a character that is not ASCII), a
 * bit string as {@code B'1010'}, a collated string as {@code 'x' COLLATE en}, the default of an
 * enum column with the name of its type ({@code 'ok'::public.mood}), a {@code DECIMAL} without
 * the scale of its column, and an infinite {@code FLOAT} as {@code +Inf}.</p>
 *
 * @author Virag Tripathi
 */
public class CockroachDBDefaultValueConverter implements DefaultValueConverter {

    private static final Logger LOGGER = LoggerFactory.getLogger(CockroachDBDefaultValueConverter.class);

    /**
     * The first and the last {@code DATE} and the last {@code TIMESTAMP} that the schema carries as the default
     * of a column. A sink that creates a column from the schema writes the default into the definition of the
     * column. The Debezium JDBC sink fails at a default in a year of more than four digits and at an infinite
     * {@code DATE} or {@code TIMESTAMP} default, and it loses the era of a {@code DATE} default before the
     * common era. A column with such a default has no default in the schema.
     */
    private static final int EARLIEST_DEFAULT_DATE = CockroachDBTemporalConversions.parseDateDays("0001-01-01");
    private static final int LATEST_DEFAULT_DATE = CockroachDBTemporalConversions.parseDateDays("9999-12-31");
    private static final long LATEST_DEFAULT_TIMESTAMP = CockroachDBTemporalConversions.parseTimestampMicros("9999-12-31T23:59:59.999999");

    private static final Pattern CRDB_TYPE_ANNOTATION = Pattern.compile(":::[A-Za-z0-9_ ]+(\\[\\])?$");
    private static final Pattern PG_TYPE_CAST = Pattern.compile("::[A-Za-z0-9_ ]+(\\[\\])?$");
    private static final Pattern FUNCTION_CALL = Pattern.compile("^[A-Za-z_][A-Za-z0-9_]*\\s*\\(");

    /** A part of the name of a type: in double quotes, or as it is, with the spaces of a name such as BIT VARYING. */
    private static final String NAME_PART = "(?:\"(?:[^\"]|\"\")+\"|[A-Za-z_][A-Za-z0-9_$ ]*)";

    /**
     * What can follow a string that is a default by itself: a collation, and a cast to a type. Anything else
     * makes the string a part of an expression.
     */
    private static final Pattern AFTER_LITERAL = Pattern.compile(
            "\\s*(?:COLLATE\\s+(?:\"[^\"]+\"|[A-Za-z0-9_\\-]+))?\\s*(?::::?\\s*" + NAME_PART + "(?:\\." + NAME_PART + ")*"
                    + "(?:\\(\\s*\\d+\\s*(?:,\\s*\\d+\\s*)?\\))?(?:\\[\\])*)?\\s*",
            Pattern.CASE_INSENSITIVE);

    private static final Set<String> KEYWORD_DEFAULTS = new HashSet<>();
    static {
        KEYWORD_DEFAULTS.add("CURRENT_TIMESTAMP");
        KEYWORD_DEFAULTS.add("CURRENT_DATE");
        KEYWORD_DEFAULTS.add("CURRENT_TIME");
        KEYWORD_DEFAULTS.add("LOCALTIMESTAMP");
        KEYWORD_DEFAULTS.add("LOCALTIME");
        KEYWORD_DEFAULTS.add("NOW");
        KEYWORD_DEFAULTS.add("TRANSACTION_TIMESTAMP");
        KEYWORD_DEFAULTS.add("STATEMENT_TIMESTAMP");
    }

    private final Map<String, Mapper> mappers = new HashMap<>();
    private final CockroachDBValueConverterProvider valueConverterProvider;

    public CockroachDBDefaultValueConverter() {
        this(new CockroachDBValueConverterProvider());
    }

    public CockroachDBDefaultValueConverter(CockroachDBValueConverterProvider valueConverterProvider) {
        this.valueConverterProvider = valueConverterProvider;
        register("BOOL", (c, v) -> Boolean.parseBoolean(v));
        register("BOOLEAN", (c, v) -> Boolean.parseBoolean(v));

        register("INT2", (c, v) -> Short.parseShort(v));
        register("SMALLINT", (c, v) -> Short.parseShort(v));
        register("INT16", (c, v) -> Short.parseShort(v));

        register("INT4", (c, v) -> Integer.parseInt(v));
        register("INT", (c, v) -> Integer.parseInt(v));
        register("INTEGER", (c, v) -> Integer.parseInt(v));
        register("INT32", (c, v) -> Integer.parseInt(v));

        register("INT8", (c, v) -> Long.parseLong(v));
        register("BIGINT", (c, v) -> Long.parseLong(v));
        register("INT64", (c, v) -> Long.parseLong(v));
        register("SERIAL", (c, v) -> Long.parseLong(v));

        // CockroachDB writes an infinite default as +Inf or -Inf. A column whose default is infinite or NaN has
        // no default in the schema: the Debezium JDBC sink fails when it writes such a default into the
        // definition of a column that it creates. A default that a FLOAT4 cannot hold (1e+39) is infinite in
        // the row.
        Mapper float4Mapper = (c, v) -> {
            final Double special = specialFloat(v);
            final float value = special != null ? special.floatValue() : Float.parseFloat(v);
            return Float.isFinite(value) ? Float.valueOf(value) : null;
        };
        register("FLOAT4", float4Mapper);
        register("REAL", float4Mapper);

        Mapper float8Mapper = (c, v) -> {
            final Double special = specialFloat(v);
            final double value = special != null ? special.doubleValue() : Double.parseDouble(v);
            return Double.isFinite(value) ? Double.valueOf(value) : null;
        };
        register("FLOAT8", float8Mapper);
        register("DOUBLE PRECISION", float8Mapper);
        register("FLOAT", float8Mapper);

        // DECIMAL/NUMERIC schemas are string-backed in CockroachDBValueConverterProvider
        register("NUMERIC", CockroachDBDefaultValueConverter::decimalText);
        register("DECIMAL", CockroachDBDefaultValueConverter::decimalText);
        register("DEC", CockroachDBDefaultValueConverter::decimalText);

        Mapper passthroughString = (c, v) -> v;
        register("VARCHAR", passthroughString);
        register("CHAR", passthroughString);
        // CHAR(n). CockroachDB does not pad the value of an event.
        register("BPCHAR", passthroughString);
        register("CITEXT", passthroughString);
        register("CHARACTER VARYING", passthroughString);
        register("TEXT", passthroughString);
        register("STRING", passthroughString);
        register("NAME", passthroughString);
        register("UUID", passthroughString);
        register("INET", passthroughString);
        register("JSON", passthroughString);
        register("JSONB", passthroughString);
        register("INTERVAL", passthroughString);
        // GEOGRAPHY and GEOMETRY get no default: CockroachDB writes the default as EWKB in hex, and an
        // event carries GeoJSON.
        register("ENUM", passthroughString);
        register("BIT", passthroughString);
        register("VARBIT", passthroughString);
        register("BIT VARYING", passthroughString);

        // A DATE default outside the years 1 to 9999 is left out, see EARLIEST_DEFAULT_DATE.
        Mapper dateMapper = (c, v) -> {
            final Integer days = CockroachDBTemporalConversions.parseDateDays(v);
            return days != null && days >= EARLIEST_DEFAULT_DATE && days <= LATEST_DEFAULT_DATE ? days : null;
        };
        register("DATE", dateMapper);

        // CockroachDB writes temporal defaults as SQL literals with a space separator (for example
        // '2026-01-01 12:00:00'), an hour-only offset (for example '+00') and the suffix BC for a year
        // before the common era. Reuse the shared
        // conversions so the default value matches the schema type each temporal column maps to:
        // TIMESTAMP -> MicroTimestamp (long), TIMESTAMPTZ -> ZonedTimestamp (string),
        // TIME -> MicroTime (long), TIMETZ -> ZonedTime (string).
        // An infinite TIMESTAMP default and one after the year 9999 are left out, see LATEST_DEFAULT_TIMESTAMP.
        Mapper microTimestampMapper = (c, v) -> {
            final Long micros = CockroachDBTemporalConversions.parseTimestampMicros(CockroachDBTemporalConversions.sqlLiteralToEventText(v));
            return micros != null && micros != CockroachDBTemporalConversions.NEGATIVE_INFINITY_TIMESTAMP && micros <= LATEST_DEFAULT_TIMESTAMP ? micros : null;
        };
        register("TIMESTAMP", microTimestampMapper);
        register("TIMESTAMP WITHOUT TIME ZONE", microTimestampMapper);

        // CockroachDB writes the default of a TIMESTAMPTZ column in the time zone of the session, which is
        // the time zone of the JVM. The default is moved to UTC, the offset that the value of an event has.
        // A default after the year 9999 is left out, see LATEST_DEFAULT_TIMESTAMP: such a year has a sign.
        Mapper zonedTimestampMapper = (c, v) -> {
            final String timestamp = CockroachDBTemporalConversions.normalizeZonedTimestampToUtc(CockroachDBTemporalConversions.sqlLiteralToEventText(v));
            return timestamp != null && timestamp.startsWith("+") ? null : timestamp;
        };
        register("TIMESTAMPTZ", zonedTimestampMapper);
        register("TIMESTAMP WITH TIME ZONE", zonedTimestampMapper);

        Mapper microTimeMapper = (c, v) -> CockroachDBTemporalConversions.parseTimeMicros(v);
        register("TIME", microTimeMapper);
        register("TIME WITHOUT TIME ZONE", microTimeMapper);

        Mapper zonedTimeMapper = (c, v) -> CockroachDBTemporalConversions.normalizeZonedTime(v);
        register("TIMETZ", zonedTimeMapper);
        register("TIME WITH TIME ZONE", zonedTimeMapper);

        // CockroachDB reports the default of a BYTES column as a hex literal, for example
        // '\x0102':::BYTES. The default in the schema is that value in the form of the emitted
        // values, which binary.handling.mode decides: bytes, or a base64 or hex string.
        Mapper bytesMapper = (c, v) -> valueConverterProvider.encodeBinary(decodeHexLiteral(v));
        register("BYTEA", bytesMapper);
        register("BYTES", bytesMapper);
        register("BLOB", bytesMapper);

        // pgvector-compatible VECTOR type (CockroachDB 24.2+): '[1.0,2.0,3.0]':::VECTOR
        register("VECTOR", (c, v) -> parseVector(v));
    }

    /**
     * Decodes the hex literal of a BYTES default ({@code \x} followed by hex digits). Any other text
     * is no value that the connector can tell, so the column gets no default in the schema.
     */
    static byte[] decodeHexLiteral(String literal) {
        if (!literal.startsWith("\\x") || literal.length() % 2 != 0) {
            throw new IllegalArgumentException("Not a hex literal");
        }
        byte[] bytes = new byte[(literal.length() - 2) / 2];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) (hexDigit(literal.charAt(2 + i * 2)) * 16 + hexDigit(literal.charAt(3 + i * 2)));
        }
        return bytes;
    }

    private static int hexDigit(char c) {
        int value = "0123456789abcdef".indexOf(Character.toLowerCase(c));
        if (value < 0) {
            throw new IllegalArgumentException("Not a hex literal");
        }
        return value;
    }

    static List<Double> parseVector(String literal) {
        String s = literal.trim();
        if (s.startsWith("[") && s.endsWith("]")) {
            s = s.substring(1, s.length() - 1);
        }
        s = s.trim();
        if (s.isEmpty()) {
            return new ArrayList<>();
        }
        String[] parts = s.split(",");
        List<Double> out = new ArrayList<>(parts.length);
        for (String p : parts) {
            out.add(Double.parseDouble(p.trim()));
        }
        return out;
    }

    private void register(String typeName, Mapper mapper) {
        mappers.put(typeName.toUpperCase(Locale.ROOT), mapper);
    }

    @Override
    public Optional<Object> parseDefaultValue(Column column, String defaultValueExpression) {
        if (defaultValueExpression == null) {
            return Optional.empty();
        }

        String expr = defaultValueExpression.trim();
        if (expr.isEmpty() || "NULL".equalsIgnoreCase(expr) || expr.toUpperCase(Locale.ROOT).startsWith("NULL:")) {
            return Optional.empty();
        }

        // A string, an escape string or a bit string. Anything else is a number, a keyword or a call.
        final boolean literal = startsWithLiteral(expr);
        final String stripped = literal ? null : stripTypeAnnotation(expr);
        if (!literal && (KEYWORD_DEFAULTS.contains(stripped.toUpperCase(Locale.ROOT)) || isFunctionCall(stripped))) {
            return Optional.empty();
        }

        String typeName = column.typeName();
        if (typeName == null) {
            return Optional.empty();
        }

        String key = typeName.toUpperCase(Locale.ROOT);
        Mapper mapper = mappers.get(key);
        if (mapper == null && key.endsWith("[]")) {
            // CRDB array defaults arrive as e.g. ARRAY['a','b']:::STRING[] - pass through as the raw literal
            mapper = (c, v) -> v;
        }
        if (mapper == null && literal && isStringOfAnotherType(column)) {
            mapper = (c, v) -> v;
        }
        if (mapper == null) {
            LOGGER.debug("No default-value mapper for CockroachDB type '{}'; skipping default", typeName);
            return Optional.empty();
        }

        try {
            Object parsed = mapper.parse(column, literal ? valueOfLiteral(expr, key) : stripped);
            return Optional.ofNullable(parsed);
        }
        catch (Exception e) {
            LOGGER.warn("Cannot parse default value '{}' for column '{}' of type '{}'; ignoring",
                    defaultValueExpression, column.name(), typeName);
            LOGGER.debug("Default-value parsing failed", e);
            return Optional.empty();
        }
    }

    /**
     * Whether the column has a type with a name that the connector does not know and whose values are plain
     * strings: an enumerated type. The type name of such a column is the name of the enumerated type, the JDBC
     * driver reports the column as {@code VARCHAR}, and the connector emits the label.
     */
    private boolean isStringOfAnotherType(Column column) {
        if (column.jdbcType() != Types.VARCHAR) {
            return false;
        }
        final SchemaBuilder builder = valueConverterProvider.schemaBuilder(column);
        if (builder == null) {
            return false;
        }
        final Schema schema = builder.build();
        return schema.type() == Schema.Type.STRING && schema.name() == null;
    }

    private static boolean startsWithLiteral(String expr) {
        return expr.startsWith("'") || expr.startsWith("e'") || expr.startsWith("E'") || expr.startsWith("B'");
    }

    /**
     * The value of a default that is a string, an escape string or a bit string, with nothing after it but
     * a collation and a cast.
     *
     * @throws IllegalArgumentException if the text is no such default, so that the connector cannot tell the value
     */
    private static String valueOfLiteral(String expr, String typeName) {
        final boolean escapes = expr.charAt(0) == 'e' || expr.charAt(0) == 'E';
        final boolean bits = expr.charAt(0) == 'B';
        if (bits && !"BIT".equals(typeName) && !"VARBIT".equals(typeName) && !"BIT VARYING".equals(typeName)) {
            throw new IllegalArgumentException("A bit string for a column of another type");
        }
        final StringBuilder value = new StringBuilder();
        // The bytes of \x and octal escapes, until a character follows them.
        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        int i = expr.charAt(0) == '\'' ? 1 : 2;
        while (i < expr.length()) {
            final char c = expr.charAt(i);
            if (c == '\'') {
                appendBytes(value, bytes);
                if (!bits && i + 1 < expr.length() && expr.charAt(i + 1) == '\'') {
                    value.append('\'');
                    i += 2;
                    continue;
                }
                if (!AFTER_LITERAL.matcher(expr.substring(i + 1)).matches()) {
                    throw new IllegalArgumentException("A literal that is a part of an expression");
                }
                return value.toString();
            }
            if (escapes && c == '\\') {
                i = appendEscape(expr, i + 1, value, bytes);
                continue;
            }
            if (bits && c != '0' && c != '1') {
                throw new IllegalArgumentException("Not a bit string");
            }
            appendBytes(value, bytes);
            value.append(c);
            i++;
        }
        throw new IllegalArgumentException("A literal without its end");
    }

    /**
     * Reads the escape of an escape string that starts after the backslash at the given position, and returns
     * the position after it. CockroachDB writes {@code \'}, {@code \\}, {@code \b}, {@code \f}, {@code \n},
     * {@code \r}, {@code \t}, {@code \xHH} for another control character, and a Unicode escape of four or of
     * eight hex digits for a character that is not ASCII. The other escapes are the ones that it reads in a
     * statement.
     */
    private static int appendEscape(String expr, int position, StringBuilder value, ByteArrayOutputStream bytes) {
        if (position >= expr.length()) {
            throw new IllegalArgumentException("An escape without its character");
        }
        final char c = expr.charAt(position);
        switch (c) {
            case 'x':
            case 'X': {
                final int end = endOfDigits(expr, position + 1, 2, 16);
                if (end == position + 1) {
                    throw new IllegalArgumentException("An escape without its digits");
                }
                bytes.write(Integer.parseInt(expr.substring(position + 1, end), 16));
                return end;
            }
            case 'u':
            case 'U': {
                final int digits = c == 'u' ? 4 : 8;
                final int end = endOfDigits(expr, position + 1, digits, 16);
                if (end != position + 1 + digits) {
                    throw new IllegalArgumentException("An escape without its digits");
                }
                final int codePoint = Integer.parseUnsignedInt(expr.substring(position + 1, end), 16);
                if (!Character.isValidCodePoint(codePoint)) {
                    throw new IllegalArgumentException("No character");
                }
                appendBytes(value, bytes);
                value.appendCodePoint(codePoint);
                return end;
            }
            case '0':
            case '1':
            case '2':
            case '3':
            case '4':
            case '5':
            case '6':
            case '7': {
                final int end = endOfDigits(expr, position, 3, 8);
                bytes.write(Integer.parseInt(expr.substring(position, end), 8) & 0xff);
                return end;
            }
            default:
                appendBytes(value, bytes);
                value.append(escaped(c));
                return position + 1;
        }
    }

    private static char escaped(char c) {
        switch (c) {
            case 'a':
                return 0x07;
            case 'b':
                return '\b';
            case 'f':
                return '\f';
            case 'n':
                return '\n';
            case 'r':
                return '\r';
            case 't':
                return '\t';
            case 'v':
                return 0x0b;
            default:
                // A quote, a backslash, and any other character stand for themselves.
                return c;
        }
    }

    /** The position after the digits of the given radix that start at the given position, at most {@code count} of them. */
    private static int endOfDigits(String expr, int position, int count, int radix) {
        int end = position;
        while (end < expr.length() && end < position + count && Character.digit(expr.charAt(end), radix) >= 0) {
            end++;
        }
        return end;
    }

    /** Appends the characters that the bytes of the escapes before this position are in UTF-8. */
    private static void appendBytes(StringBuilder value, ByteArrayOutputStream bytes) {
        if (bytes.size() == 0) {
            return;
        }
        try {
            value.append(StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes.toByteArray())));
        }
        catch (CharacterCodingException e) {
            throw new IllegalArgumentException("Bytes that are no text", e);
        }
        bytes.reset();
    }

    /**
     * The text of a DECIMAL default as the value of an event has it: in the scale of the column, rounded as
     * CockroachDB rounds the default when it stores it, and {@code NaN}, {@code Infinity} and
     * {@code -Infinity} for the values that are no numbers.
     */
    private static String decimalText(Column column, String text) {
        switch (text.toLowerCase(Locale.ROOT)) {
            case "nan":
                return "NaN";
            case "inf":
            case "+inf":
            case "infinity":
            case "+infinity":
                return "Infinity";
            case "-inf":
            case "-infinity":
                return "-Infinity";
            default:
                final BigDecimal value = new BigDecimal(text);
                return (column.scale().isPresent() ? value.setScale(column.scale().get(), RoundingMode.HALF_UP) : value).toPlainString();
        }
    }

    /** NaN or an infinite value in one of the forms in which CockroachDB writes it, or null for a number. */
    private static Double specialFloat(String text) {
        switch (text.toLowerCase(Locale.ROOT)) {
            case "nan":
                return Double.NaN;
            case "inf":
            case "+inf":
            case "infinity":
            case "+infinity":
                return Double.POSITIVE_INFINITY;
            case "-inf":
            case "-infinity":
                return Double.NEGATIVE_INFINITY;
            default:
                return null;
        }
    }

    static String stripTypeAnnotation(String expr) {
        String s = CRDB_TYPE_ANNOTATION.matcher(expr).replaceFirst("");
        if (s.equals(expr)) {
            s = PG_TYPE_CAST.matcher(expr).replaceFirst("");
        }
        return s.trim();
    }

    static boolean isFunctionCall(String expr) {
        return FUNCTION_CALL.matcher(expr).find();
    }

    @FunctionalInterface
    private interface Mapper {
        Object parse(Column column, String value) throws Exception;
    }
}
