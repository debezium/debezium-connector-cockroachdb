/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Conversions from the temporal strings CockroachDB emits into the wire shapes the Debezium time
 * logical types require. Shared by the change-record emitter (streaming row values), the value
 * converter (schema-typed values), and the default-value converter (column defaults), so all three
 * agree on a single representation per type.
 *
 * <p>CockroachDB emits temporal values as JSON strings in an enriched changefeed, and as quoted SQL
 * literals in column defaults. The relevant shapes are:</p>
 *
 * <ul>
 *   <li>{@code TIMESTAMP} (no zone): {@code 2026-06-15T14:36:34.873} -> {@link io.debezium.time.MicroTimestamp}
 *       (microseconds since epoch, interpreted as UTC).</li>
 *   <li>{@code TIMESTAMPTZ}: {@code 2026-06-15T14:36:34.873Z} -> {@link io.debezium.time.ZonedTimestamp}
 *       (ISO-8601 string with an offset).</li>
 *   <li>{@code TIME} (no zone): {@code 14:36:34.873} -> {@link io.debezium.time.MicroTime}
 *       (microseconds since midnight).</li>
 *   <li>{@code TIMETZ}: {@code 14:36:34.873+00} -> {@link io.debezium.time.ZonedTime}
 *       (ISO-8601 string with an offset).</li>
 * </ul>
 *
 * <p>The zoned types are the subtle ones. {@code ZonedTimestamp} parses with
 * {@link DateTimeFormatter#ISO_OFFSET_DATE_TIME} and {@code ZonedTime} with
 * {@link DateTimeFormatter#ISO_OFFSET_TIME}; both require an offset. CockroachDB writes the offset in
 * the hour-only {@code +HH} form (for example {@code 14:36:34.873+00}), which those formatters reject,
 * and a zoneless value can also reach the zoned path (for example an old row replayed after a column
 * was altered between {@code TIMESTAMP} and {@code TIMESTAMPTZ}). Both cases are normalized here so the
 * emitted string always satisfies the logical type, rather than passing the raw value straight through.</p>
 *
 * <p>CockroachDB writes the values at the edges of the types in forms that the ISO formats of
 * {@code java.time} do not read:</p>
 *
 * <ul>
 *   <li>A year of more than four digits has no sign ({@code 10000-01-01T00:00:00}), and ISO-8601 wants one.</li>
 *   <li>A {@code DATE} before the common era has the suffix {@code BC} ({@code 0044-03-15 BC}), and so has
 *       the default of a {@code TIMESTAMP} or {@code TIMESTAMPTZ} column. A {@code TIMESTAMP} or
 *       {@code TIMESTAMPTZ} value of an event has a negative year, as in ISO-8601.</li>
 *   <li>The end of the day is {@code 24:00:00}.</li>
 *   <li>An infinite {@code DATE} is {@code infinity} or {@code -infinity}. An infinite {@code TIMESTAMP} or
 *       {@code TIMESTAMPTZ} is a timestamp after the latest or before the earliest one that the type has
 *       ({@code 294277-01-01T23:59:59.999999} and {@code -4714-11-23T00:00:00}).</li>
 * </ul>
 *
 * <p>The fields of the Debezium time types have no infinity. The connector emits the values that the
 * PostgreSQL connector emits for it, so that a consumer finds the same for both databases: the days of the
 * date {@code -5877611-06-22} for a {@code DATE} that is {@code -infinity}, the largest and the smallest
 * value of the field for a {@code TIMESTAMP}, and the texts {@code infinity} and {@code -infinity} for a
 * {@code TIMESTAMPTZ}. A {@code DATE} that is {@code infinity} is the exception. Its field is {@code null}:
 * the PostgreSQL connector emits the days of the date {@code +5877611-06-21} for it, which the Debezium JDBC
 * sink cannot write. The end of the day is a day of microseconds for a {@code TIME}. For a {@code TIMETZ}
 * it is {@code 24:00:00Z} at UTC, as in the PostgreSQL connector, and the start of the day at another
 * offset, because the field has no other text for it.</p>
 *
 * @author Virag Tripathi
 */
final class CockroachDBTemporalConversions {

    private static final Logger LOGGER = LoggerFactory.getLogger(CockroachDBTemporalConversions.class);

    /**
     * Parses an ISO-8601 timestamp whose offset is the hour-only {@code +HH} form (or {@code Z}) that
     * CockroachDB can emit. {@link DateTimeFormatter#ISO_OFFSET_DATE_TIME} requires at least
     * {@code +HH:MM}, so this covers the hour-only case before the UTC fallback.
     */
    private static final DateTimeFormatter HOUR_OFFSET_DATE_TIME = new DateTimeFormatterBuilder()
            .append(DateTimeFormatter.ISO_LOCAL_DATE_TIME)
            .appendOffset("+HH", "Z")
            .toFormatter();

    /**
     * Parses an ISO-8601 time whose offset is the hour-only {@code +HH} form (or {@code Z}). This is
     * the common CockroachDB shape for {@code TIMETZ} (for example {@code 14:36:34.873+00}).
     */
    private static final DateTimeFormatter HOUR_OFFSET_TIME = new DateTimeFormatterBuilder()
            .append(DateTimeFormatter.ISO_LOCAL_TIME)
            .appendOffset("+HH", "Z")
            .toFormatter();

    /** The text of infinity: the value of a {@code DATE} in an event, and the default of a column. */
    static final String POSITIVE_INFINITY = "infinity";

    /** The text of negative infinity. */
    static final String NEGATIVE_INFINITY = "-infinity";

    /** The days since the epoch that stand for a negative infinite {@code DATE}, as in the PostgreSQL connector. */
    static final int NEGATIVE_INFINITY_DATE = Math.toIntExact(LocalDate.parse("-5877611-06-22").toEpochDay());

    /**
     * The microseconds that stand for an infinite {@code TIMESTAMP}. The PostgreSQL connector emits the largest
     * value of the field: its infinite timestamp is after every one that the microseconds can hold.
     */
    static final long POSITIVE_INFINITY_TIMESTAMP = Long.MAX_VALUE;

    /** The microseconds that stand for a negative infinite {@code TIMESTAMP}: the smallest value of the field. */
    static final long NEGATIVE_INFINITY_TIMESTAMP = Long.MIN_VALUE;

    /** The microseconds of {@code 24:00:00}, the end of the day. */
    static final long END_OF_DAY_MICROS = TimeUnit.DAYS.toMicros(1);

    /** The earliest timestamp that CockroachDB stores. What is before it is negative infinity. */
    private static final Instant EARLIEST_TIMESTAMP = LocalDateTime.of(-4713, 11, 24, 0, 0, 0).toInstant(ZoneOffset.UTC);

    /** The latest timestamp that CockroachDB stores. What is after it is infinity. */
    private static final Instant LATEST_TIMESTAMP = LocalDateTime.of(294276, 12, 31, 23, 59, 59, 999_999_000).toInstant(ZoneOffset.UTC);

    /** A date as CockroachDB writes it: the year without a sign, and {@code BC} for a year before the common era. */
    private static final Pattern DATE = Pattern.compile("(\\d{4,9})-(\\d{2})-(\\d{2})( BC)?");

    /** A year of more than four digits at the start of a value, where ISO-8601 wants a sign. */
    private static final Pattern YEAR_WITHOUT_SIGN = Pattern.compile("^\\d{5,}-");

    /** The end of the day, and what follows it: nothing for a {@code TIME}, the offset for a {@code TIMETZ}. */
    private static final Pattern END_OF_DAY = Pattern.compile("24:00:00(?:\\.0{1,6})?(.*)");

    private static final String END_OF_DAY_TIME = "24:00:00";

    private static final String START_OF_DAY_TIME = "00:00:00";

    private CockroachDBTemporalConversions() {
    }

    /**
     * Parses a CockroachDB {@code DATE} string into the days since the epoch for {@link io.debezium.time.Date}.
     * Returns {@code null} for null, empty, or unparseable input, and for an infinite date: the PostgreSQL
     * connector emits the days of the date {@code +5877611-06-21} for it, and the Debezium JDBC sink fails at
     * that value ("date is out of range"). The value for a negative infinite date is one that the sink writes
     * as {@code -infinity}.
     */
    static Integer parseDateDays(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        String v = value.trim();
        if (POSITIVE_INFINITY.equals(v)) {
            LOGGER.warn("Cannot parse date '{}', returning null", value);
            return null;
        }
        if (NEGATIVE_INFINITY.equals(v)) {
            return NEGATIVE_INFINITY_DATE;
        }
        try {
            Matcher date = DATE.matcher(v);
            if (!date.matches()) {
                return Math.toIntExact(LocalDate.parse(v).toEpochDay());
            }
            int year = Integer.parseInt(date.group(1));
            // The ISO calendar has a year 0, which is 1 BC.
            int isoYear = date.group(4) == null ? year : 1 - year;
            return Math.toIntExact(LocalDate.of(isoYear, Integer.parseInt(date.group(2)), Integer.parseInt(date.group(3))).toEpochDay());
        }
        catch (DateTimeException | ArithmeticException e) {
            LOGGER.warn("Cannot parse date '{}', returning null", value);
            return null;
        }
    }

    /**
     * Converts the SQL literal of a {@code TIMESTAMP} or {@code TIMESTAMPTZ} column default into the text
     * that a changefeed event has for the same value: {@code T} between the date and the time, and a negative
     * year in place of the suffix {@code BC}.
     */
    static String sqlLiteralToEventText(String literal) {
        String v = literal.trim();
        boolean beforeCommonEra = v.endsWith(" BC");
        if (beforeCommonEra) {
            v = v.substring(0, v.length() - " BC".length());
        }
        v = v.replace(' ', 'T');
        int endOfYear = v.indexOf('-');
        if (!beforeCommonEra || endOfYear <= 0) {
            return v;
        }
        try {
            // The ISO calendar has a year 0, which is 1 BC.
            long isoYear = 1 - Long.parseLong(v.substring(0, endOfYear));
            return (isoYear < 0 ? "-" : "") + String.format(Locale.ROOT, "%04d", Math.abs(isoYear)) + v.substring(endOfYear);
        }
        catch (NumberFormatException e) {
            return v;
        }
    }

    /**
     * Parses a CockroachDB timestamp string into microseconds since epoch for
     * {@link io.debezium.time.MicroTimestamp}.
     *
     * <p>Handles {@code TIMESTAMPTZ} with a trailing {@code Z} or an explicit {@code +HH:MM} offset,
     * and {@code TIMESTAMP} without a zone (interpreted as UTC, matching Debezium's convention for
     * timestamps without a time zone). Returns {@code null} for null, empty, or unparseable input, and for
     * a timestamp after {@code 294247-01-10T04:00:54.775806}: 64 bits cannot hold the microseconds of a later
     * one, and the largest value stands for infinity.</p>
     */
    static Long parseTimestampMicros(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        String v = withSignedYear(value.trim());
        if (POSITIVE_INFINITY.equals(v)) {
            return POSITIVE_INFINITY_TIMESTAMP;
        }
        if (NEGATIVE_INFINITY.equals(v)) {
            return NEGATIVE_INFINITY_TIMESTAMP;
        }
        Instant instant = parseInstant(v);
        if (instant == null) {
            LOGGER.warn("Cannot parse timestamp '{}', returning null", value);
            return null;
        }
        if (instant.isAfter(LATEST_TIMESTAMP)) {
            return POSITIVE_INFINITY_TIMESTAMP;
        }
        if (instant.isBefore(EARLIEST_TIMESTAMP)) {
            return NEGATIVE_INFINITY_TIMESTAMP;
        }
        try {
            long micros = toMicros(instant);
            if (micros != POSITIVE_INFINITY_TIMESTAMP) {
                return micros;
            }
        }
        catch (ArithmeticException e) {
            // The microseconds do not fit in 64 bits.
        }
        LOGGER.warn("Timestamp '{}' is after the latest one that the field can hold, returning null", value);
        return null;
    }

    private static Instant parseInstant(String v) {
        // TIMESTAMPTZ with a trailing 'Z'.
        try {
            return Instant.parse(v);
        }
        catch (DateTimeParseException ignored) {
        }
        // TIMESTAMPTZ with an explicit offset (for example +00:00).
        try {
            return ZonedDateTime.parse(v, DateTimeFormatter.ISO_DATE_TIME).toInstant();
        }
        catch (DateTimeParseException ignored) {
        }
        // TIMESTAMP without time zone (no offset): interpret as UTC.
        try {
            return LocalDateTime.parse(v, DateTimeFormatter.ISO_LOCAL_DATE_TIME).toInstant(ZoneOffset.UTC);
        }
        catch (DateTimeParseException e) {
            return null;
        }
    }

    /** ISO-8601 wants a sign before a year of more than four digits, and CockroachDB writes none. */
    private static String withSignedYear(String v) {
        return YEAR_WITHOUT_SIGN.matcher(v).find() ? "+" + v : v;
    }

    /**
     * Parses a CockroachDB {@code TIME} string ({@code HH:mm:ss[.ffffff]}) into microseconds since
     * midnight for {@link io.debezium.time.MicroTime}. The end of the day, {@code 24:00:00}, is a day of
     * microseconds. Returns {@code null} for null, empty, or unparseable input.
     */
    static Long parseTimeMicros(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        Matcher endOfDay = END_OF_DAY.matcher(value.trim());
        if (endOfDay.matches() && endOfDay.group(1).isEmpty()) {
            return END_OF_DAY_MICROS;
        }
        try {
            return LocalTime.parse(value.trim(), DateTimeFormatter.ISO_LOCAL_TIME).toNanoOfDay() / 1_000L;
        }
        catch (DateTimeParseException e) {
            LOGGER.warn("Cannot parse time '{}', returning null", value);
            return null;
        }
    }

    /**
     * Normalizes a CockroachDB {@code TIMESTAMPTZ} value into an offset-qualified ISO-8601 string that
     * satisfies {@link io.debezium.time.ZonedTimestamp} ({@link DateTimeFormatter#ISO_OFFSET_DATE_TIME}).
     * An hour-only {@code +HH} offset is widened to {@code +HH:MM}, and a zoneless value is interpreted
     * as UTC. An infinite value is {@code infinity} or {@code -infinity}, which is no such string: the
     * PostgreSQL connector emits the same, and the JDBC sink writes it as infinity. Returns {@code null} for
     * null, empty, or unparseable input.
     */
    static String normalizeZonedTimestamp(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        String v = withSignedYear(value.trim());
        if (POSITIVE_INFINITY.equals(v) || NEGATIVE_INFINITY.equals(v)) {
            return v;
        }
        OffsetDateTime timestamp = parseOffsetDateTime(v);
        if (timestamp == null) {
            LOGGER.warn("Cannot normalize timestamptz '{}', returning null", value);
            return null;
        }
        Instant instant = timestamp.toInstant();
        if (instant.isAfter(LATEST_TIMESTAMP)) {
            return POSITIVE_INFINITY;
        }
        if (instant.isBefore(EARLIEST_TIMESTAMP)) {
            return NEGATIVE_INFINITY;
        }
        return timestamp.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
    }

    /**
     * Normalizes a CockroachDB {@code TIMESTAMPTZ} value like {@link #normalizeZonedTimestamp(String)} and
     * moves it to UTC, the offset that the value of an event has. CockroachDB writes the default of a
     * {@code TIMESTAMPTZ} column in the time zone of the session, which for the connector is the time zone
     * of the JVM, and the default in the schema of a record must not depend on that.
     */
    static String normalizeZonedTimestampToUtc(String value) {
        String normalized = normalizeZonedTimestamp(value);
        if (normalized == null || POSITIVE_INFINITY.equals(normalized) || NEGATIVE_INFINITY.equals(normalized)) {
            return normalized;
        }
        return OffsetDateTime.parse(normalized, DateTimeFormatter.ISO_OFFSET_DATE_TIME)
                .withOffsetSameInstant(ZoneOffset.UTC)
                .format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
    }

    private static OffsetDateTime parseOffsetDateTime(String v) {
        // Already offset-qualified (Z, +HH:MM, ...): canonicalize via the target formatter.
        try {
            return OffsetDateTime.parse(v, DateTimeFormatter.ISO_OFFSET_DATE_TIME);
        }
        catch (DateTimeParseException ignored) {
        }
        // Hour-only offset (for example +00): widen to +HH:MM.
        try {
            return OffsetDateTime.parse(v, HOUR_OFFSET_DATE_TIME);
        }
        catch (DateTimeParseException ignored) {
        }
        // Zoneless: interpret as UTC.
        try {
            return LocalDateTime.parse(v, DateTimeFormatter.ISO_LOCAL_DATE_TIME).atOffset(ZoneOffset.UTC);
        }
        catch (DateTimeParseException e) {
            return null;
        }
    }

    /**
     * Normalizes a CockroachDB {@code TIMETZ} value into an offset-qualified ISO-8601 string that
     * satisfies {@link io.debezium.time.ZonedTime} ({@link DateTimeFormatter#ISO_OFFSET_TIME}). An
     * hour-only {@code +HH} offset (the shape CockroachDB emits, for example {@code +00}) is widened to
     * {@code +HH:MM}, and a zoneless value is interpreted as UTC. The end of the day at UTC is
     * {@code 24:00:00Z}, which is no such string: the PostgreSQL connector emits the same, and the JDBC sink
     * writes it as the end of the day. At another offset the end of the day is the start of the day,
     * {@code 00:00:00} with the offset: the same time of the day in a text that a consumer can parse. Returns
     * {@code null} for null, empty, or unparseable input.
     */
    static String normalizeZonedTime(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        String v = value.trim();
        Matcher endOfDay = END_OF_DAY.matcher(v);
        if (endOfDay.matches()) {
            try {
                String offsetText = endOfDay.group(1);
                ZoneOffset offset = offsetText.isEmpty() ? ZoneOffset.UTC : ZoneOffset.of(offsetText);
                return (ZoneOffset.UTC.equals(offset) ? END_OF_DAY_TIME : START_OF_DAY_TIME) + offset.getId();
            }
            catch (DateTimeException e) {
                LOGGER.warn("Cannot normalize timetz '{}', returning null", value);
                return null;
            }
        }
        // Already offset-qualified (Z, +HH:MM, ...): canonicalize via the target formatter.
        try {
            return OffsetTime.parse(v, DateTimeFormatter.ISO_OFFSET_TIME)
                    .format(DateTimeFormatter.ISO_OFFSET_TIME);
        }
        catch (DateTimeParseException ignored) {
        }
        // Hour-only offset (for example +00): widen to +HH:MM.
        try {
            return OffsetTime.parse(v, HOUR_OFFSET_TIME)
                    .format(DateTimeFormatter.ISO_OFFSET_TIME);
        }
        catch (DateTimeParseException ignored) {
        }
        // Zoneless: interpret as UTC.
        try {
            return LocalTime.parse(v, DateTimeFormatter.ISO_LOCAL_TIME)
                    .atOffset(ZoneOffset.UTC)
                    .format(DateTimeFormatter.ISO_OFFSET_TIME);
        }
        catch (DateTimeParseException e) {
            LOGGER.warn("Cannot normalize timetz '{}', returning null", value);
            return null;
        }
    }

    private static long toMicros(Instant instant) {
        return Math.addExact(Math.multiplyExact(instant.getEpochSecond(), 1_000_000L), instant.getNano() / 1_000L);
    }
}
