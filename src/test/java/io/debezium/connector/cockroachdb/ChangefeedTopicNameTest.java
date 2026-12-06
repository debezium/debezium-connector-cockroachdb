/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;

/**
 * The names of the changefeed topics (debezium/dbz#3247). The pairs of name and topic are the ones of
 * {@code TestSQLNameToKafkaName} in CockroachDB, and
 * {@link io.debezium.connector.cockroachdb.integration.CockroachDBTopicNamesIT} reads the topics of such tables.
 *
 * @author Virag Tripathi
 */
public class ChangefeedTopicNameTest {

    @Test
    void nameOfAcceptedCharactersStaysAsItIs() {
        for (String name : List.of("foo", "abcdefghijklmnopqrstuvwxyz", "ABCDEFGHIJKLMNOPQRSTUVWXYZ", "0123456789_-.",
                "crdb.testdb.public.orders", "env-prod-testdb.public.order_items")) {
            assertThat(ChangefeedTopicName.of(name)).isEqualTo(name);
        }
    }

    @Test
    void otherCharacterBecomesItsCodePoint() {
        assertThat(ChangefeedTopicName.of("!")).isEqualTo("_u0021_");
        assertThat(ChangefeedTopicName.of("!@#$%^&*()"))
                .isEqualTo("_u0021__u0040__u0023__u0024__u0025__u005e__u0026__u002a__u0028__u0029_");
        assertThat(ChangefeedTopicName.of("foo!")).isEqualTo("foo_u0021_");
        assertThat(ChangefeedTopicName.of("!bar")).isEqualTo("_u0021_bar");
        assertThat(ChangefeedTopicName.of("foo!bar")).isEqualTo("foo_u0021_bar");
        assertThat(ChangefeedTopicName.of("/")).isEqualTo("_u002f_");
        assertThat(ChangefeedTopicName.of("\u2603")).isEqualTo("_u2603_");
        assertThat(ChangefeedTopicName.of("\u0000")).isEqualTo("_u0000_");
        assertThat(ChangefeedTopicName.of("\u0080")).isEqualTo("_u0080_");
    }

    @Test
    void characterBeyondTheBasicPlaneHasEightDigits() {
        assertThat(ChangefeedTopicName.of(new String(Character.toChars(0x10FFFF)))).isEqualTo("_u0010ffff_");
        assertThat(ChangefeedTopicName.of("a" + new String(Character.toChars(0x1F600)) + "b")).isEqualTo("a_u0001f600_b");
    }

    @Test
    void partThatLooksLikeAnEscapeIsEscapedCharacterByCharacter() {
        assertThat(ChangefeedTopicName.of("foo_u0021_bar"))
                .isEqualTo("foo_u005f__u0075__u0030__u0030__u0032__u0031__u005f_bar");
        assertThat(ChangefeedTopicName.of("crdb.testdb.public.events_u2024_archive"))
                .isEqualTo("crdb.testdb.public.events_u005f__u0075__u0032__u0030__u0032__u0034__u005f_archive");
        // Upper case digits look like an escape as well.
        assertThat(ChangefeedTopicName.of("_u2F_")).isEqualTo("_u005f__u0075__u0032__u0046__u005f_");
    }

    @Test
    void partWithoutTwoToEightHexadecimalDigitsDoesNotLookLikeAnEscape() {
        for (String name : List.of("_u1_", "_u123456789_", "_uzz_", "u0021_", "_u0021", "_U0021_")) {
            assertThat(ChangefeedTopicName.of(name)).isEqualTo(name);
        }
    }

    @Test
    void underscoreThatEndsOneEscapeDoesNotStartTheNext() {
        // "_u00_" looks like an escape, and what follows it starts with "u", not with "_u".
        assertThat(ChangefeedTopicName.of("x_u00_u0021_y"))
                .isEqualTo("x_u005f__u0075__u0030__u0030__u005f_u0021_y");
    }

    @Test
    void dotAndTwoDotsAreEscapedWhenTheyAreTheWholeName() {
        assertThat(ChangefeedTopicName.of(".")).isEqualTo("_u002e_");
        assertThat(ChangefeedTopicName.of("..")).isEqualTo("_u002e__u002e_");
        assertThat(ChangefeedTopicName.of("...")).isEqualTo("...");
    }

    @Test
    void nameOfMoreThan249CharactersIsCut() {
        final String exact = "a".repeat(249);
        assertThat(ChangefeedTopicName.of(exact)).isEqualTo(exact);
        assertThat(ChangefeedTopicName.of(exact + "b")).isEqualTo(exact);
        // The length counts after the escaping, and the cut can go through an escape.
        assertThat(ChangefeedTopicName.of("a".repeat(245) + "$")).isEqualTo("a".repeat(245) + "_u00");
    }

    @Test
    void namesOfTablesWithCharactersThatKafkaDoesNotAccept() {
        assertThat(ChangefeedTopicName.of("crdb.testdb.public.t$dollar")).isEqualTo("crdb.testdb.public.t_u0024_dollar");
        assertThat(ChangefeedTopicName.of("crdb.testdb.public.Order Items")).isEqualTo("crdb.testdb.public.Order_u0020_Items");
        assertThat(ChangefeedTopicName.of("crdb.testdb.public.caf\u00e9")).isEqualTo("crdb.testdb.public.caf_u00e9_");
    }
}
