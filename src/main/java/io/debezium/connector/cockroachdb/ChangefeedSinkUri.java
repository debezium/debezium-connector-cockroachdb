/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import java.sql.SQLException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The sink URI of a changefeed, for logs, for error messages and for the consumer of the connector. The URI
 * carries the connection parameters of the sink, so a log or an error message shows it masked, alone and
 * inside a {@code CREATE CHANGEFEED} statement, which an error message of CockroachDB can repeat.
 */
final class ChangefeedSinkUri {

    static final String MASK = "********";

    private static final Pattern SCHEME = Pattern.compile("^[A-Za-z][A-Za-z0-9+._-]*://");
    private static final Pattern SINK_CLAUSE = Pattern.compile("\\bINTO\\s+'");
    private static final int MAX_DEPTH = 20;

    private ChangefeedSinkUri() {
    }

    /**
     * Returns the URI with its user information, its path, its fragment and the value of every parameter
     * replaced. The scheme, the hosts, the ports and the names of the parameters stay.
     */
    static String mask(String uri) {
        if (uri == null || uri.isEmpty()) {
            return uri;
        }
        final Matcher scheme = SCHEME.matcher(uri);
        final int authorityStart = scheme.find() ? scheme.end() : 0;
        final int authorityEnd = endOfAuthority(uri, authorityStart);
        final int fragment = indexOrLength(uri, '#', authorityEnd);
        final int query = Math.min(indexOrLength(uri, '?', authorityEnd), fragment);
        final String authority = uri.substring(authorityStart, authorityEnd);
        final String path = uri.substring(authorityEnd, query);
        final StringBuilder masked = new StringBuilder(uri.length());
        masked.append(uri, 0, authorityStart);
        final int at = authority.lastIndexOf('@');
        if (path.indexOf('@') >= 0) {
            // The user information can hold a slash, and then the hosts come after it.
            masked.append(MASK);
        }
        else {
            masked.append(at < 0 ? authority : MASK + authority.substring(at));
        }
        masked.append(path.length() > 1 ? path.charAt(0) + MASK : path);
        if (query < fragment) {
            masked.append('?');
            final String[] parameters = uri.substring(query + 1, fragment).split("&", -1);
            for (int i = 0; i < parameters.length; i++) {
                final int equals = parameters[i].indexOf('=');
                masked.append(i == 0 ? "" : "&");
                if (equals >= 0) {
                    masked.append(parameters[i], 0, equals + 1).append(MASK);
                }
                else if (!parameters[i].isEmpty()) {
                    masked.append(MASK);
                }
            }
        }
        if (fragment < uri.length()) {
            masked.append('#').append(fragment + 1 < uri.length() ? MASK : "");
        }
        return masked.toString();
    }

    /**
     * Returns the text with the given sink URIs masked, with the URI of every {@code INTO '...'} clause
     * masked, and with every other URI of the scheme of the given ones masked: CockroachDB reports a URI that
     * it cannot parse in a quoted form, which differs from the configured value. The longer URI goes first:
     * the URI of the statement starts with the configured one.
     */
    static String redact(String text, String... sinkUris) {
        if (text == null || text.isEmpty()) {
            return text;
        }
        String redacted = text;
        final String[] longestFirst = Arrays.stream(sinkUris)
                .filter(uri -> uri != null && !uri.isEmpty())
                .sorted(Comparator.comparingInt(String::length).reversed())
                .toArray(String[]::new);
        final Set<String> schemes = new LinkedHashSet<>();
        for (String uri : longestFirst) {
            redacted = redacted.replace(uri, mask(uri));
            final Matcher scheme = SCHEME.matcher(uri);
            if (scheme.find()) {
                schemes.add(scheme.group());
            }
        }
        redacted = maskUris(redacted, SINK_CLAUSE, true);
        for (String scheme : schemes) {
            redacted = maskUris(redacted, Pattern.compile(Pattern.quote(scheme), Pattern.CASE_INSENSITIVE), false);
        }
        return redacted;
    }

    /**
     * Returns the failure itself when none of its messages carries a sink URI, and else a copy with the same
     * SQL state, error code and stack trace and with masked messages. The copy does not have the original
     * as its cause, because the original has the unmasked message.
     */
    static SQLException redact(SQLException failure, String... sinkUris) {
        if (!carriesSinkUri(failure, sinkUris)) {
            return failure;
        }
        final SQLException copy = copyOf(failure, sinkUris);
        if (failure.getCause() != null && !carriesSinkUri(failure.getCause(), sinkUris)) {
            copy.initCause(failure.getCause());
        }
        int count = 0;
        for (SQLException next = failure.getNextException(); next != null && count < MAX_DEPTH; next = next.getNextException(), count++) {
            copy.setNextException(copyOf(next, sinkUris));
        }
        return copy;
    }

    /**
     * The brokers of a Kafka sink URI for the consumer of the connector: the hosts and ports alone, without
     * the scheme, the user information, a path and the parameters.
     */
    static String bootstrapServers(String sinkUri) {
        final Matcher scheme = SCHEME.matcher(sinkUri);
        final int start = scheme.find() ? scheme.end() : 0;
        final String authority = sinkUri.substring(start, endOfAuthority(sinkUri, start));
        final int at = authority.lastIndexOf('@');
        return at < 0 ? authority : authority.substring(at + 1);
    }

    private static SQLException copyOf(SQLException failure, String... sinkUris) {
        final SQLException copy = new SQLException(redact(failure.getMessage(), sinkUris), failure.getSQLState(), failure.getErrorCode());
        copy.setStackTrace(failure.getStackTrace());
        return copy;
    }

    private static boolean carriesSinkUri(Throwable failure, String... sinkUris) {
        int depth = 0;
        for (Throwable t = failure; t != null && depth < MAX_DEPTH; t = t.getCause(), depth++) {
            if (!Objects.equals(t.getMessage(), redact(t.getMessage(), sinkUris))) {
                return true;
            }
            if (t instanceof SQLException) {
                int count = 0;
                for (SQLException next = ((SQLException) t).getNextException(); next != null && count < MAX_DEPTH; next = next.getNextException(), count++) {
                    if (!Objects.equals(next.getMessage(), redact(next.getMessage(), sinkUris))) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /**
     * Masks every URI that the pattern finds. The URI starts where the match starts, or after the match. It
     * can be long, so its end is found by a scan and not by a pattern.
     */
    private static String maskUris(String text, Pattern start, boolean afterMatch) {
        final Matcher matcher = start.matcher(text);
        final StringBuilder result = new StringBuilder(text.length());
        int copied = 0;
        while (matcher.find(copied)) {
            final int from = afterMatch ? matcher.end() : matcher.start();
            final int end = Math.max(endOfUri(text, from), matcher.end());
            result.append(text, copied, from).append(mask(text.substring(from, end)));
            copied = end;
        }
        return result.append(text, copied, text.length()).toString();
    }

    /** The index at which the URI that starts at the given index ends: at the quote that closes it, or else at a blank. */
    private static int endOfUri(String text, int from) {
        final char before = from == 0 ? ' ' : text.charAt(from - 1);
        if (before == '\'') {
            return endOfLiteral(text, from);
        }
        if (before == '"') {
            return endOfQuoted(text, from);
        }
        for (int i = from; i < text.length(); i++) {
            final char c = text.charAt(i);
            if (Character.isWhitespace(c) || c == '\'' || c == '"') {
                return i;
            }
        }
        return text.length();
    }

    /** The index of the double quote that ends the quoted text that starts at the given index, or the length of the text. */
    private static int endOfQuoted(String text, int from) {
        for (int i = from; i < text.length(); i++) {
            final char c = text.charAt(i);
            if (c == '\\') {
                i++;
            }
            else if (c == '"') {
                return i;
            }
        }
        return text.length();
    }

    /** The index of the quote that ends the string literal that starts at the given index, or the length of the text. */
    private static int endOfLiteral(String text, int from) {
        int i = from;
        while (i < text.length()) {
            if (text.charAt(i) != '\'') {
                i++;
            }
            else if (i + 1 < text.length() && text.charAt(i + 1) == '\'') {
                i += 2;
            }
            else {
                return i;
            }
        }
        return text.length();
    }

    private static int indexOrLength(String text, char c, int from) {
        final int index = text.indexOf(c, from);
        return index < 0 ? text.length() : index;
    }

    private static int endOfAuthority(String uri, int from) {
        for (int i = from; i < uri.length(); i++) {
            final char c = uri.charAt(i);
            if (c == '/' || c == '?' || c == '#') {
                return i;
            }
        }
        return uri.length();
    }
}
