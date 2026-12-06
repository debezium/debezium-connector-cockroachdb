/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb.serialization;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonFactoryBuilder;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamWriteConstraints;
import com.fasterxml.jackson.core.util.JsonParserDelegate;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;

/**
 * Factory for the Jackson {@link ObjectMapper} used to parse changefeed JSON.
 *
 * <p>All changefeed payload parsing must go through this factory so numeric handling is
 * consistent across the connector. Changefeed JSON carries DECIMAL values as JSON numbers with
 * the full source precision; the default Jackson representation for them is a Java double,
 * which silently rounds anything above roughly 15 to 17 significant digits. Parsing them as
 * {@link java.math.BigDecimal} preserves the source digits exactly.</p>
 *
 * <p>A changefeed event carries the values of a row, so a number, a string, a name or a nested value in
 * it is as long and as deep as the value in the table. Jackson 2.15 and later refuse by default a number
 * of more than 1,000 characters, a string of more than 20,000,000 characters and a value that is nested
 * more than 1,000 levels deep, and Jackson 2.16 and later a name of more than 50,000 characters. A
 * DECIMAL, a STRING, a BYTES or a JSONB value can exceed them, so the mapper lifts these limits.</p>
 *
 * <p>A Kafka Connect worker provides its own Jackson. Before Jackson 2.16 a number that is infinite as
 * a double, such as the DECIMAL {@code 1E+309}, was kept as that double in place of its digits. The
 * parsers of the mapper keep the digits on every release.</p>
 *
 * @author Virag Tripathi
 */
public final class ChangefeedJsonMapper {

    /** Writes the leaves of a value in {@link #writeNested(JsonNode)}, in the way {@link JsonNode#toString()} writes them. */
    private static final ObjectMapper TEXT_WRITER = textWriter();

    private ChangefeedJsonMapper() {
    }

    public static ObjectMapper create() {
        ObjectMapper mapper = new ObjectMapper(factory())
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        // Keep the exact scale the changefeed emits (DECIMAL columns are padded to their
        // declared scale); the default node factory strips trailing zeros.
        mapper.setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
        return mapper;
    }

    private static JsonFactory factory() {
        try {
            return ReadLimits.factoryWithoutLimits();
        }
        catch (LinkageError e) {
            // The Jackson release of this Kafka Connect worker is older than 2.15. It has no such limits.
            return new ExactNumberFactory();
        }
    }

    /**
     * Returns the JSON text of a value of a changefeed event: the text of {@link JsonNode#toString()}, also
     * for a value that is nested deeper than Jackson writes by default.
     */
    public static String toJsonText(JsonNode value) {
        try {
            return value.toString();
        }
        catch (RuntimeException | StackOverflowError e) {
            // Jackson 2.16 and later refuse to write a value that is nested more than 1,000 levels deep, and
            // releases before 2.14 write a value with a call per level.
            return writeNested(value);
        }
    }

    /**
     * Writes the JSON text of a value without a call per level and without a limit for the depth. The text is
     * the one that {@link JsonNode#toString()} returns for a value that it can write.
     */
    static String writeNested(JsonNode value) {
        final StringWriter text = new StringWriter();
        try (JsonGenerator generator = TEXT_WRITER.getFactory().createGenerator(text)) {
            final Deque<OpenValue> open = new ArrayDeque<>();
            JsonNode next = value;
            while (next != null || !open.isEmpty()) {
                if (next != null) {
                    if (next.isArray()) {
                        generator.writeStartArray();
                        open.push(new OpenValue(next, false));
                    }
                    else if (next.isObject()) {
                        generator.writeStartObject();
                        open.push(new OpenValue(next, true));
                    }
                    else {
                        TEXT_WRITER.writeTree(generator, next);
                    }
                    next = null;
                    continue;
                }
                final OpenValue current = open.peek();
                if (current.object && current.names.hasNext()) {
                    final String name = current.names.next();
                    generator.writeFieldName(name);
                    next = current.value.get(name);
                }
                else if (!current.object && current.elements.hasNext()) {
                    next = current.elements.next();
                }
                else {
                    open.pop();
                    if (current.object) {
                        generator.writeEndObject();
                    }
                    else {
                        generator.writeEndArray();
                    }
                }
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return text.toString();
    }

    private static ObjectMapper textWriter() {
        ObjectMapper writer = new ObjectMapper();
        try {
            WriteLimits.lift(writer);
        }
        catch (LinkageError e) {
            // The Jackson release of this Kafka Connect worker is older than 2.16. It has no such limit.
        }
        return writer;
    }

    /** An array or an object whose end is not written yet, and what is left of it to write. */
    private static final class OpenValue {

        private final JsonNode value;
        private final boolean object;
        private final Iterator<String> names;
        private final Iterator<JsonNode> elements;

        OpenValue(JsonNode value, boolean object) {
            this.value = value;
            this.object = object;
            this.names = object ? value.fieldNames() : null;
            this.elements = object ? null : value.elements();
        }
    }

    /**
     * A factory whose parsers say of no number that it is not a number. The mapper reads no {@code NaN}
     * token, and Jackson before 2.16 answered the question with yes for a number that is infinite as a
     * double, and then kept the double. With the answer no, Jackson reads the digits of the text.
     */
    private static final class ExactNumberFactory extends JsonFactory {

        private static final long serialVersionUID = 1L;

        ExactNumberFactory() {
        }

        ExactNumberFactory(JsonFactoryBuilder builder) {
            super(builder);
        }

        private ExactNumberFactory(ExactNumberFactory source) {
            super(source, null);
        }

        @Override
        public JsonFactory copy() {
            return new ExactNumberFactory(this);
        }

        @Override
        public JsonParser createParser(String content) throws IOException {
            return new ExactNumberParser(super.createParser(content));
        }

        @Override
        public JsonParser createParser(byte[] content) throws IOException {
            return new ExactNumberParser(super.createParser(content));
        }

        @Override
        public JsonParser createParser(Reader content) throws IOException {
            return new ExactNumberParser(super.createParser(content));
        }

        @Override
        public JsonParser createParser(InputStream content) throws IOException {
            return new ExactNumberParser(super.createParser(content));
        }
    }

    private static final class ExactNumberParser extends JsonParserDelegate {

        ExactNumberParser(JsonParser parser) {
            super(parser);
        }

        @Override
        public boolean isNaN() {
            return false;
        }
    }

    /**
     * Kept in a class of its own: the limits exist since Jackson 2.15, and a Kafka Connect worker
     * provides its own Jackson. On an older release this class fails to link, and nothing else does.
     */
    private static final class ReadLimits {

        private ReadLimits() {
        }

        static JsonFactory factoryWithoutLimits() {
            StreamReadConstraints.Builder limits = StreamReadConstraints.builder()
                    .maxNumberLength(Integer.MAX_VALUE)
                    .maxStringLength(Integer.MAX_VALUE)
                    .maxNestingDepth(Integer.MAX_VALUE);
            try {
                NameLimit.lift(limits);
            }
            catch (LinkageError e) {
                // Jackson 2.15 has no limit for the length of a name.
            }
            // The factory gets the limits when it is built: Jackson 2.16.0 and 2.16.1 do not apply a limit
            // for the length of a name that is set afterwards.
            return new ExactNumberFactory(new JsonFactoryBuilder().streamReadConstraints(limits.build()));
        }
    }

    /** Kept in a class of its own: the limit exists since Jackson 2.16. */
    private static final class NameLimit {

        private NameLimit() {
        }

        static void lift(StreamReadConstraints.Builder limits) {
            limits.maxNameLength(Integer.MAX_VALUE);
        }
    }

    /** Kept in a class of its own: the limit exists since Jackson 2.16. */
    private static final class WriteLimits {

        private WriteLimits() {
        }

        static void lift(ObjectMapper mapper) {
            mapper.getFactory().setStreamWriteConstraints(StreamWriteConstraints.builder()
                    .maxNestingDepth(Integer.MAX_VALUE)
                    .build());
        }
    }
}
