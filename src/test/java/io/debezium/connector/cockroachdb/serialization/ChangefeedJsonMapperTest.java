/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb.serialization;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Unit tests for {@link ChangefeedJsonMapper}.
 *
 * <p>A changefeed event carries the values of a row, so the size of a number or of a string in it is the
 * size of the value in the table. Jackson refuses a number of more than 1,000 characters, a string of
 * more than 20,000,000 characters, a name of more than 50,000 characters and a value that is nested more
 * than 1,000 levels deep unless the limits are lifted (debezium/dbz#3250).</p>
 *
 * @author Virag Tripathi
 */
public class ChangefeedJsonMapperTest {

    @Test
    public void readsDecimalOfMoreThanAThousandDigits() throws Exception {
        // CockroachDB stores and emits a DECIMAL like this one, written as ('1' || repeat('0', 1200))::DECIMAL.
        String digits = "1" + "0".repeat(1200);

        JsonNode event = ChangefeedJsonMapper.create().readTree("{\"after\": {\"id\": 14, \"dec\": " + digits + "}}");

        assertThat(event.path("after").path("dec").decimalValue()).isEqualTo(new BigDecimal(digits));
        assertThat(event.path("after").path("dec").decimalValue().toPlainString()).isEqualTo(digits);
    }

    @Test
    public void readsDecimalWithMoreThanAThousandFractionalDigits() throws Exception {
        String number = "0." + "0".repeat(1499) + "1";

        JsonNode event = ChangefeedJsonMapper.create().readTree("{\"dec\": " + number + "}");

        assertThat(event.path("dec").decimalValue().toPlainString()).isEqualTo(number);
    }

    @Test
    public void readsStringOfMoreThanTwentyMillionCharacters() throws Exception {
        String text = "x".repeat(20_000_001);

        JsonNode event = ChangefeedJsonMapper.create().readTree("{\"s\": \"" + text + "\"}");

        assertThat(event.path("s").asText()).hasSize(20_000_001);
    }

    @Test
    public void keepsTheDigitsAndTheScaleOfADecimal() throws Exception {
        JsonNode event = ChangefeedJsonMapper.create().readTree("{\"dec\": 9999999999.999999999000000000}");

        assertThat(event.path("dec").decimalValue().toPlainString()).isEqualTo("9999999999.999999999000000000");
    }

    @Test
    public void readsDecimalBeyondTheRangeOfADouble() throws Exception {
        // The texts of a changefeed event on CockroachDB v25.4 for the DECIMAL values 1E+309, -1E+400, 1E-400
        // and a number of 400 digits with a fraction. As a double the first, the second and the last are
        // infinite, and Jackson before 2.16 then kept the double in place of the digits.
        String digits = "1" + "2".repeat(399) + ".5";
        JsonNode event = ChangefeedJsonMapper.create()
                .readTree("{\"a\": 1E+309, \"b\": -1E+400, \"c\": 1E-400, \"d\": " + digits + "}");

        assertThat(event.path("a").isBigDecimal()).isTrue();
        assertThat(event.path("a").decimalValue().toPlainString()).isEqualTo("1" + "0".repeat(309));
        assertThat(event.path("b").decimalValue().toPlainString()).isEqualTo("-1" + "0".repeat(400));
        assertThat(event.path("c").decimalValue().toPlainString()).isEqualTo("0." + "0".repeat(399) + "1");
        assertThat(event.path("d").decimalValue().toPlainString()).isEqualTo(digits);
    }

    @Test
    public void readsNameOfMoreThanFiftyThousandCharacters() throws Exception {
        // CockroachDB stores and emits a JSONB value with a key of any length.
        String name = "k".repeat(50_001);

        JsonNode event = ChangefeedJsonMapper.create().readTree("{\"after\": {\"doc\": {\"" + name + "\": 1}}}");

        assertThat(event.path("after").path("doc").path(name).asInt()).isEqualTo(1);
    }

    @Test
    public void readsValueNestedMoreThanAThousandLevels() throws Exception {
        // CockroachDB stores and emits a JSONB value like ('[' x 5000 || ']' x 5000)::JSONB.
        String arrays = "[".repeat(5_000) + "]".repeat(5_000);
        String objects = "{\"a\":".repeat(5_000) + "1" + "}".repeat(5_000);

        JsonNode event = ChangefeedJsonMapper.create().readTree("{\"after\": {\"arrays\": " + arrays + ", \"objects\": " + objects + "}}");

        JsonNode innermost = event.path("after").path("arrays");
        int depth = 0;
        while (innermost.isArray() && innermost.size() == 1) {
            innermost = innermost.get(0);
            depth++;
        }
        assertThat(depth).isEqualTo(4_999);
        assertThat(ChangefeedJsonMapper.toJsonText(event.path("after").path("arrays"))).isEqualTo(arrays);
        assertThat(ChangefeedJsonMapper.toJsonText(event.path("after").path("objects"))).isEqualTo(objects);
    }

    @Test
    public void readsAndWritesAValueNestedAMillionLevels() throws Exception {
        String arrays = "[".repeat(1_000_000) + "]".repeat(1_000_000);

        JsonNode value = ChangefeedJsonMapper.create().readTree(arrays);

        assertThat(ChangefeedJsonMapper.toJsonText(value)).isEqualTo(arrays);
    }

    @Test
    public void textOfAValueIsTheTextThatJacksonWrites() throws Exception {
        ObjectMapper mapper = ChangefeedJsonMapper.create();
        for (String json : List.of(
                "\"pending\"", "1", "1.50", "1E+5", "-0.0", "true", "false", "null", "[]", "{}", "[[]]", "[{}]", "{\"a\":{}}",
                "{\"a\": [1, 2, {\"b\": null}], \"s\": \"x\"}",
                "[1, \"two\", 3.0, true, null, [4, [5, [6]]], {\"k\": {\"k\": {\"k\": []}}}]",
                "{\"text\": \"quote \\\" backslash \\\\ slash / tab \\t newline \\n control \\u0001 unicode \\u00e9 \\ud83d\\ude00\"}",
                "{\"\": \"empty name\", \"a b\": 1, \"a\\\"b\": 2, \"\\u00e9\": 3}",
                "{\"n\": 123456789012345678901234567890, \"d\": 0.000000000000000000000000000001, \"e\": 1.0E+20}")) {
            JsonNode value = mapper.readTree(json);

            assertThat(ChangefeedJsonMapper.toJsonText(value)).as(json).isEqualTo(value.toString());
            assertThat(ChangefeedJsonMapper.writeNested(value)).as(json).isEqualTo(value.toString());
        }
    }
}
