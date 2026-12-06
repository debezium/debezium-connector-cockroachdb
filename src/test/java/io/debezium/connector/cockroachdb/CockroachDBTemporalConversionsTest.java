/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.postgresql.PGStatement;

import io.debezium.time.MicroTimestamp;
import io.debezium.time.ZonedTime;

/**
 * Unit tests for {@link CockroachDBTemporalConversions}, covering the temporal strings CockroachDB
 * emits (in both enriched changefeed JSON and SQL column defaults) against the Debezium time logical
 * type contracts: {@code MicroTimestamp}/{@code MicroTime} (long) and {@code ZonedTimestamp}/
 * {@code ZonedTime} (offset-qualified ISO-8601 string).
 *
 * @author Virag Tripathi
 */
public class CockroachDBTemporalConversionsTest {

    @Test
    public void parseTimestampMicrosHandlesZonelessAsUtc() {
        // TIMESTAMP without a zone: the format that previously regressed to null. Interpreted as UTC.
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("1970-01-01T00:00:01.000")).isEqualTo(1_000_000L);
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("1970-01-01T00:00:00.000001")).isEqualTo(1L);
        // Microsecond precision preserved (6 fractional digits).
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("1970-01-01T00:00:00.123456")).isEqualTo(123_456L);
        // No fractional seconds.
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("1970-01-01T00:00:02")).isEqualTo(2_000_000L);
        // The exact field-reported value must not be null.
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("2026-06-08T11:01:45.883")).isNotNull();
    }

    @Test
    public void parseTimestampMicrosHandlesZonedForms() {
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("1970-01-01T00:00:01Z")).isEqualTo(1_000_000L);
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("1970-01-01T00:00:00.916109Z")).isEqualTo(916_109L);
        // Explicit offset: 01:00:01 at +01:00 is epoch+1s in UTC.
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("1970-01-01T00:00:01+00:00")).isEqualTo(1_000_000L);
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("1970-01-01T01:00:01+01:00")).isEqualTo(1_000_000L);
    }

    @Test
    public void parseTimestampMicrosReturnsNullForBadInput() {
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros(null)).isNull();
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("")).isNull();
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("not-a-timestamp")).isNull();
    }

    @Test
    public void parseTimeMicrosReturnsMicrosSinceMidnight() {
        assertThat(CockroachDBTemporalConversions.parseTimeMicros("00:00:01")).isEqualTo(1_000_000L);
        assertThat(CockroachDBTemporalConversions.parseTimeMicros("00:00:00.000001")).isEqualTo(1L);
        // 11:01:45.883 = (11*3600 + 1*60 + 45)s + 0.883s = 39705.883s.
        assertThat(CockroachDBTemporalConversions.parseTimeMicros("11:01:45.883")).isEqualTo(39_705_883_000L);
        assertThat(CockroachDBTemporalConversions.parseTimeMicros(null)).isNull();
        assertThat(CockroachDBTemporalConversions.parseTimeMicros("")).isNull();
        assertThat(CockroachDBTemporalConversions.parseTimeMicros("nope")).isNull();
    }

    @Test
    public void normalizeZonedTimestampProducesOffsetQualifiedString() {
        // A zoned value (trailing Z) already satisfies ISO_OFFSET_DATE_TIME and is kept.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("2026-06-15T14:36:34.873Z"))
                .isEqualTo("2026-06-15T14:36:34.873Z");
        // A zoneless value (for example an old row replayed under a TZ schema) is interpreted as UTC.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("2026-06-15T14:36:34.873"))
                .isEqualTo("2026-06-15T14:36:34.873Z");
        // An hour-only "+HH" offset is widened to "+HH:MM".
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("2026-06-15T14:36:34.873+05"))
                .isEqualTo("2026-06-15T14:36:34.873+05:00");
        // A zero hour-only offset normalizes to Z.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("2026-06-15T14:36:34.873+00"))
                .isEqualTo("2026-06-15T14:36:34.873Z");
        // A half-hour offset is preserved.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("2026-06-15T14:36:34.873+05:30"))
                .isEqualTo("2026-06-15T14:36:34.873+05:30");
        // Field-reported zoneless values with 2 and 3 fractional digits (the exact failing inputs).
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("2026-06-07T00:16:01.07"))
                .isEqualTo("2026-06-07T00:16:01.07Z");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("2026-06-15T14:36:34.873"))
                .isEqualTo("2026-06-15T14:36:34.873Z");
    }

    @Test
    public void normalizeZonedTimestampOutputAlwaysParsesWithLogicalTypeFormatter() {
        for (String in : new String[]{ "2026-06-15T14:36:34.873", "2026-06-15T14:36:34.873Z",
                "2026-06-15T14:36:34.873+05", "2026-06-15T14:36:34.873+05:30", "2026-06-15T14:36:34-08" }) {
            String out = CockroachDBTemporalConversions.normalizeZonedTimestamp(in);
            assertThatNoException()
                    .as("normalized '%s' -> '%s' must parse with ISO_OFFSET_DATE_TIME", in, out)
                    .isThrownBy(() -> DateTimeFormatter.ISO_OFFSET_DATE_TIME.parse(out));
        }
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp(null)).isNull();
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("")).isNull();
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("not-a-timestamp")).isNull();
    }

    @Test
    public void normalizeZonedTimeWidensHourOnlyOffset() {
        // CockroachDB emits a TIMETZ offset as "+HH" (for example +02); normalize to "+HH:MM".
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("11:01:45.883+02"))
                .isEqualTo("11:01:45.883+02:00");
        // A zero hour-only offset normalizes to Z.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("14:36:34.873+00"))
                .isEqualTo("14:36:34.873Z");
        // A zoneless value is interpreted as UTC.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("14:36:34.873"))
                .isEqualTo("14:36:34.873Z");
        // A half-hour offset is preserved.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("11:01:45.883+05:30"))
                .isEqualTo("11:01:45.883+05:30");
    }

    @Test
    public void normalizeZonedTimeOutputAlwaysParsesWithLogicalTypeFormatter() {
        for (String in : new String[]{ "11:01:45.883", "14:36:34.873+00", "11:01:45.883+02",
                "11:01:45.883+05:30", "11:01:45-08" }) {
            String out = CockroachDBTemporalConversions.normalizeZonedTime(in);
            assertThatNoException()
                    .as("normalized '%s' -> '%s' must parse with ISO_OFFSET_TIME", in, out)
                    .isThrownBy(() -> DateTimeFormatter.ISO_OFFSET_TIME.parse(out));
        }
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime(null)).isNull();
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("")).isNull();
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("not-a-time")).isNull();
    }

    // ---------------------------------------------------------------------------------------
    // A TIMESTAMPTZ in UTC (debezium/dbz#3252): the default of a column, which
    // CockroachDB writes in the time zone of the session.
    // ---------------------------------------------------------------------------------------

    @Test
    public void zonedTimestampIsMovedToUtc() {
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestampToUtc("2026-07-01T06:00:00-04")).isEqualTo("2026-07-01T10:00:00Z");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestampToUtc("2026-07-01T15:30:00.5+05:30")).isEqualTo("2026-07-01T10:00:00.5Z");
        // The offset of a time before the time zones has seconds.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestampToUtc("1800-01-01T07:03:58-04:56:02")).isEqualTo("1800-01-01T12:00:00Z");
        // The date changes with the offset.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestampToUtc("2026-12-31T20:00:00-05")).isEqualTo("2027-01-01T01:00:00Z");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestampToUtc("2026-07-01T10:00:00Z")).isEqualTo("2026-07-01T10:00:00Z");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestampToUtc("2026-07-01T10:00:00+00:00")).isEqualTo("2026-07-01T10:00:00Z");
        // A value without an offset is in UTC.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestampToUtc("2026-07-01T10:00:00")).isEqualTo("2026-07-01T10:00:00Z");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestampToUtc(null)).isNull();
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestampToUtc("")).isNull();
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestampToUtc("not-a-timestamp")).isNull();
    }

    // ---------------------------------------------------------------------------------------
    // Values at the edges of the temporal types (debezium/dbz#3253). The texts are the
    // ones of a changefeed event on CockroachDB v25.4: a year of more than four digits has no
    // sign, a DATE before the common era has the suffix BC, a TIMESTAMP before the common era has
    // a negative year, infinity is "infinity" for a DATE and a timestamp outside the range of the
    // type for a TIMESTAMP and a TIMESTAMPTZ, and the end of the day is 24:00:00.
    // ---------------------------------------------------------------------------------------

    @Test
    public void dateIsReadAsDaysSinceTheEpoch() {
        assertThat(CockroachDBTemporalConversions.parseDateDays("1970-01-02")).isEqualTo(1);
        assertThat(CockroachDBTemporalConversions.parseDateDays("2026-06-08")).isEqualTo(days(2026, 6, 8));
        assertThat(CockroachDBTemporalConversions.parseDateDays("0001-01-01")).isEqualTo(days(1, 1, 1));
        assertThat(CockroachDBTemporalConversions.parseDateDays("9999-12-31")).isEqualTo(days(9999, 12, 31));
        assertThat(CockroachDBTemporalConversions.parseDateDays(null)).isNull();
        assertThat(CockroachDBTemporalConversions.parseDateDays("")).isNull();
        assertThat(CockroachDBTemporalConversions.parseDateDays("not-a-date")).isNull();
        assertThat(CockroachDBTemporalConversions.parseDateDays("2026-02-30")).isNull();
    }

    @Test
    public void dateOfAYearWithMoreThanFourDigitsIsRead() {
        assertThat(CockroachDBTemporalConversions.parseDateDays("10000-01-01")).isEqualTo(days(10000, 1, 1));
        // The latest date of CockroachDB.
        assertThat(CockroachDBTemporalConversions.parseDateDays("5874897-12-31")).isEqualTo(days(5874897, 12, 31));
    }

    @Test
    public void dateBeforeTheCommonEraIsRead() {
        // The ISO calendar has a year 0, which is 1 BC: 44 BC is the year -43.
        assertThat(CockroachDBTemporalConversions.parseDateDays("0044-03-15 BC")).isEqualTo(days(-43, 3, 15));
        assertThat(CockroachDBTemporalConversions.parseDateDays("0001-12-31 BC")).isEqualTo(days(0, 12, 31));
        // The earliest date of CockroachDB.
        assertThat(CockroachDBTemporalConversions.parseDateDays("4714-11-24 BC")).isEqualTo(days(-4713, 11, 24));
    }

    @Test
    public void negativeInfiniteDateHasTheValueOfThePostgresConnector() {
        // The days of the date -5877611-06-22, which no DATE can have.
        assertThat(CockroachDBTemporalConversions.parseDateDays("-infinity")).isEqualTo(-2147472691);
        assertThat(CockroachDBTemporalConversions.parseDateDays("-infinity")).isEqualTo((int) LocalDate.parse("-5877611-06-22").toEpochDay());
    }

    @Test
    public void infiniteDateStaysNull() {
        // The PostgreSQL connector emits 2146033979 for it, the days of the date +5877611-06-21. The Debezium
        // JDBC sink fails at that value ("date is out of range"), so the value stays null.
        assertThat(CockroachDBTemporalConversions.parseDateDays("infinity")).isNull();
    }

    @Test
    public void timestampOfAYearWithMoreThanFourDigitsIsRead() {
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("10000-01-01T00:00:00")).isEqualTo(micros("+10000-01-01T00:00:00"));
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("10000-01-01T00:00:00.000001")).isEqualTo(micros("+10000-01-01T00:00:00") + 1);
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("10000-01-01T00:00:00Z")).isEqualTo(micros("+10000-01-01T00:00:00"));
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("10000-01-01T01:00:00+01:00")).isEqualTo(micros("+10000-01-01T00:00:00"));
        // The latest timestamp that the field can hold. The microseconds of the next one are the value of infinity.
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("294247-01-10T04:00:54.775806")).isEqualTo(Long.MAX_VALUE - 1);
    }

    @Test
    public void timestampBeforeTheCommonEraIsRead() {
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("-0043-03-15T12:00:00")).isEqualTo(micros("-0043-03-15T12:00:00"));
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("0000-12-31T23:59:59.999999")).isEqualTo(micros("0000-12-31T23:59:59") + 999_999);
        // The earliest timestamp of CockroachDB.
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("-4713-11-24T00:00:00")).isEqualTo(micros("-4713-11-24T00:00:00"));
    }

    @Test
    public void infiniteTimestampHasTheValueOfThePostgresConnector() {
        // CockroachDB writes infinity as a timestamp after the latest one, and -infinity as one before the earliest.
        // The PostgreSQL connector emits the largest and the smallest value of the field for them.
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("294277-01-01T23:59:59.999999")).isEqualTo(Long.MAX_VALUE);
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("-4714-11-23T00:00:00")).isEqualTo(Long.MIN_VALUE);
        // A TIMESTAMPTZ value can reach the conversion of a TIMESTAMP column after the type of the column has changed.
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("294277-01-01T23:59:59.999999Z")).isEqualTo(Long.MAX_VALUE);
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("-4714-11-23T00:00:00Z")).isEqualTo(Long.MIN_VALUE);
        // The default of a column is the SQL literal.
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("infinity")).isEqualTo(Long.MAX_VALUE);
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("-infinity")).isEqualTo(Long.MIN_VALUE);
    }

    @Test
    public void infiniteTimestampHasTheMicrosecondsOfThePostgresConnector() {
        // What the PostgreSQL connector does with an infinite TIMESTAMP of a column with microseconds: the
        // timestamp of the driver's value in milliseconds, as microseconds since the epoch.
        assertThat(MicroTimestamp.toEpochMicros(LocalDateTime.ofInstant(Instant.ofEpochMilli(PGStatement.DATE_POSITIVE_INFINITY), ZoneOffset.UTC), null))
                .isEqualTo(CockroachDBTemporalConversions.parseTimestampMicros("infinity"));
        assertThat(MicroTimestamp.toEpochMicros(LocalDateTime.ofInstant(Instant.ofEpochMilli(PGStatement.DATE_NEGATIVE_INFINITY), ZoneOffset.UTC), null))
                .isEqualTo(CockroachDBTemporalConversions.parseTimestampMicros("-infinity"));
    }

    @Test
    public void timestampThatMicrosecondsSinceTheEpochCannotHoldIsNotRead() {
        // The latest timestamp of CockroachDB is 30 years after the latest one that 64 bits can hold.
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("294247-01-10T04:00:54.775808")).isNull();
        // The microseconds of this one are the value of infinity, which a timestamp that is not infinite must not get.
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("294247-01-10T04:00:54.775807")).isNull();
        assertThat(CockroachDBTemporalConversions.parseTimestampMicros("294276-12-31T23:59:59.999999")).isNull();
    }

    @Test
    public void zonedTimestampOfAYearWithMoreThanFourDigitsIsRead() {
        // ISO-8601 writes a year of more than four digits with a sign.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("10000-01-01T00:00:00Z")).isEqualTo("+10000-01-01T00:00:00Z");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("10000-01-01T00:00:00.5+05")).isEqualTo("+10000-01-01T00:00:00.5+05:00");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("10000-01-01T00:00:00")).isEqualTo("+10000-01-01T00:00:00Z");
        // The latest timestamp of CockroachDB.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("294276-12-31T23:59:59.999999Z")).isEqualTo("+294276-12-31T23:59:59.999999Z");
    }

    @Test
    public void zonedTimestampBeforeTheCommonEraIsRead() {
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("-0043-03-15T12:00:00Z")).isEqualTo("-0043-03-15T12:00:00Z");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("0000-12-31T23:59:59.999999Z")).isEqualTo("0000-12-31T23:59:59.999999Z");
        // The earliest timestamp of CockroachDB.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("-4713-11-24T00:00:00Z")).isEqualTo("-4713-11-24T00:00:00Z");
    }

    @Test
    public void infiniteZonedTimestampHasTheValueOfThePostgresConnector() {
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("294277-01-01T23:59:59.999999Z")).isEqualTo("infinity");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("-4714-11-23T00:00:00Z")).isEqualTo("-infinity");
        // The default of a column is the SQL literal, and a value that was read already is read as itself.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("infinity")).isEqualTo("infinity");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp("-infinity")).isEqualTo("-infinity");
        // Infinity has no time zone.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestampToUtc("infinity")).isEqualTo("infinity");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestampToUtc("-infinity")).isEqualTo("-infinity");
        // The latest timestamp in a time zone ahead of UTC is in the year after, and it is no infinity.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestampToUtc("294277-01-01T05:29:59.999999+05:30"))
                .isEqualTo("+294276-12-31T23:59:59.999999Z");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTimestampToUtc("-0043-03-15T07:03:58-04:56:02")).isEqualTo("-0043-03-15T12:00:00Z");
    }

    @Test
    public void zonedTimestampThatWasReadAlreadyIsReadAsItself() {
        // The value converter gets the value that the record emitter has read from the event.
        for (String value : new String[]{ "+10000-01-01T00:00:00Z", "+294276-12-31T23:59:59.999999Z", "-0043-03-15T12:00:00Z",
                "2026-06-15T14:36:34.873+05:30" }) {
            assertThat(CockroachDBTemporalConversions.normalizeZonedTimestamp(value)).isEqualTo(value);
            assertThatNoException().isThrownBy(() -> DateTimeFormatter.ISO_OFFSET_DATE_TIME.parse(value));
        }
    }

    @Test
    public void endOfTheDayIsADayOfMicroseconds() {
        assertThat(CockroachDBTemporalConversions.parseTimeMicros("24:00:00")).isEqualTo(86_400_000_000L);
        assertThat(CockroachDBTemporalConversions.parseTimeMicros("24:00:00.000000")).isEqualTo(86_400_000_000L);
        assertThat(CockroachDBTemporalConversions.parseTimeMicros("23:59:59.999999")).isEqualTo(86_399_999_999L);
        assertThat(CockroachDBTemporalConversions.parseTimeMicros("00:00:00")).isEqualTo(0L);
        assertThat(CockroachDBTemporalConversions.parseTimeMicros("24:00:01")).isNull();
    }

    @Test
    public void endOfTheDayAtUtcStaysTheEndOfTheDay() {
        // The PostgreSQL connector emits the end of the day at UTC as 24:00:00Z.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("24:00:00+00")).isEqualTo("24:00:00Z");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("24:00:00-00")).isEqualTo("24:00:00Z");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("24:00:00+00:00")).isEqualTo("24:00:00Z");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("24:00:00.000000+00")).isEqualTo("24:00:00Z");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("24:00:00Z")).isEqualTo("24:00:00Z");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("24:00:00")).isEqualTo("24:00:00Z");
        // The start of the day is another value.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("00:00:00+00")).isEqualTo("00:00:00Z");
    }

    @Test
    public void endOfTheDayAtAnotherOffsetIsATimeThatTheTypeHas() {
        // io.debezium.time.ZonedTime has no 24:00:00, and a consumer that parses the field would fail on it.
        // The value is the same time of the day with the same offset, which is what the connector emitted
        // for an offset of full hours before.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("24:00:00-08")).isEqualTo("00:00:00-08:00");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("24:00:00+05")).isEqualTo("00:00:00+05:00");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("24:00:00+05:30")).isEqualTo("00:00:00+05:30");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("24:00:00-15:59")).isEqualTo("00:00:00-15:59");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("24:00:00.000000-15:59")).isEqualTo("00:00:00-15:59");
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("24:00:00+05:30:15")).isEqualTo("00:00:00+05:30:15");
        for (String value : List.of("24:00:00-08", "24:00:00+05:30", "24:00:00-15:59", "24:00:00+05:30:15", "00:00:00-15:59", "23:59:59.999999+14")) {
            assertThatNoException().isThrownBy(() -> ZonedTime.FORMATTER.parse(CockroachDBTemporalConversions.normalizeZonedTime(value)));
        }
        // The start of the day at such an offset is the same value.
        assertThat(CockroachDBTemporalConversions.normalizeZonedTime("00:00:00-15:59")).isEqualTo("00:00:00-15:59");
    }

    @Test
    public void sqlLiteralOfADefaultIsReadLikeTheTextOfAnEvent() {
        assertThat(CockroachDBTemporalConversions.sqlLiteralToEventText("2026-01-01 12:00:00")).isEqualTo("2026-01-01T12:00:00");
        assertThat(CockroachDBTemporalConversions.sqlLiteralToEventText("2026-01-01 10:00:00+00")).isEqualTo("2026-01-01T10:00:00+00");
        assertThat(CockroachDBTemporalConversions.sqlLiteralToEventText("10000-01-01 00:00:00")).isEqualTo("10000-01-01T00:00:00");
        assertThat(CockroachDBTemporalConversions.sqlLiteralToEventText("0044-03-15 12:00:00 BC")).isEqualTo("-0043-03-15T12:00:00");
        assertThat(CockroachDBTemporalConversions.sqlLiteralToEventText("0044-03-15 12:00:00+00 BC")).isEqualTo("-0043-03-15T12:00:00+00");
        assertThat(CockroachDBTemporalConversions.sqlLiteralToEventText("0001-12-31 23:59:59 BC")).isEqualTo("0000-12-31T23:59:59");
        assertThat(CockroachDBTemporalConversions.sqlLiteralToEventText("infinity")).isEqualTo("infinity");
        assertThat(CockroachDBTemporalConversions.sqlLiteralToEventText("-infinity")).isEqualTo("-infinity");
    }

    private static int days(int year, int month, int day) {
        return (int) LocalDate.of(year, month, day).toEpochDay();
    }

    /** The microseconds since the epoch of a timestamp without fraction, in the ISO form of {@link LocalDateTime}. */
    private static long micros(String isoLocalDateTime) {
        return LocalDateTime.parse(isoLocalDateTime).toEpochSecond(ZoneOffset.UTC) * 1_000_000L;
    }
}
