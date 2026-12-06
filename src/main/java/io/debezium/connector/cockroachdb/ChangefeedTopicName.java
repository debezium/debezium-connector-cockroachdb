/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The name of the Kafka topic that a CockroachDB changefeed writes the events of a table to.
 *
 * <p>With {@code full_table_name} a changefeed puts the name together as
 * {@code <topic_prefix><database>.<schema>.<table>} and then escapes it, because Kafka accepts only the
 * characters {@code a-z}, {@code A-Z}, {@code 0-9}, {@code .}, {@code _} and {@code -} in a topic name. Every
 * other character becomes {@code _u<hex>_} with the code point of the character, for example {@code _u0020_}
 * for a space. Before that, a part of the name that looks like such an escape gets every one of its characters
 * escaped, so that two different names never have the same topic. A topic name of more than 249 characters is
 * cut to 249.</p>
 *
 * <p>The rules are the ones of {@code SQLNameToKafkaName} in
 * {@code pkg/ccl/changefeedccl/changefeedbase/name.go} of CockroachDB.</p>
 *
 * @author Virag Tripathi
 */
final class ChangefeedTopicName {

    /** The longest topic name that Kafka accepts. */
    static final int MAX_LENGTH = 249;

    /** A part of a name that looks like an escaped character. */
    private static final Pattern ESCAPE = Pattern.compile("_u[0-9a-fA-F]{2,8}_");

    private ChangefeedTopicName() {
    }

    /**
     * Returns the name of the topic that CockroachDB writes to.
     *
     * @param name the topic prefix, followed by the names of the database, the schema and the table with a
     *            dot between them
     */
    static String of(String name) {
        // Kafka accepts neither of the two as a topic name.
        if (".".equals(name)) {
            return escape('.');
        }
        if ("..".equals(name)) {
            return escape('.') + escape('.');
        }
        final String escaped = escapeOtherCharacters(escapeWhatLooksLikeAnEscape(name));
        return escaped.length() > MAX_LENGTH ? escaped.substring(0, MAX_LENGTH) : escaped;
    }

    private static String escapeWhatLooksLikeAnEscape(String name) {
        final Matcher matcher = ESCAPE.matcher(name);
        if (!matcher.find()) {
            return name;
        }
        final StringBuilder result = new StringBuilder(name.length() + 64);
        int end = 0;
        do {
            result.append(name, end, matcher.start());
            for (int i = matcher.start(); i < matcher.end(); i++) {
                result.append(escape(name.charAt(i)));
            }
            end = matcher.end();
        } while (matcher.find());
        return result.append(name, end, name.length()).toString();
    }

    private static String escapeOtherCharacters(String name) {
        final StringBuilder result = new StringBuilder(name.length());
        name.codePoints().forEach(codePoint -> {
            if (isAccepted(codePoint)) {
                result.append((char) codePoint);
            }
            else {
                result.append(escape(codePoint));
            }
        });
        return result.toString();
    }

    private static boolean isAccepted(int codePoint) {
        return codePoint >= 'a' && codePoint <= 'z'
                || codePoint >= 'A' && codePoint <= 'Z'
                || codePoint >= '0' && codePoint <= '9'
                || codePoint == '.' || codePoint == '_' || codePoint == '-';
    }

    private static String escape(int codePoint) {
        return String.format(Locale.ROOT, codePoint <= 0x10000 ? "_u%04x_" : "_u%08x_", codePoint);
    }
}
