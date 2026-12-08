/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;

import org.junit.jupiter.api.Test;

public class ChangefeedSinkUriTest {

    private static final String SECRET = "s3cret";
    private static final String URI = "kafka://broker-1:9093,broker-2:9093?sasl_enabled=true&sasl_user=app&sasl_password=" + SECRET;
    private static final String MASKED = "kafka://broker-1:9093,broker-2:9093?sasl_enabled=********&sasl_user=********&sasl_password=********";

    @Test
    public void masksTheValueOfEveryParameter() {
        assertThat(ChangefeedSinkUri.mask(URI)).isEqualTo(MASKED);
    }

    @Test
    public void masksTheUserInformationAndThePath() {
        assertThat(ChangefeedSinkUri.mask("kafka://app:" + SECRET + "@broker:9093")).isEqualTo("kafka://********@broker:9093");
        assertThat(ChangefeedSinkUri.mask("webhook-https://host:443/hooks/" + SECRET + "?insecure_tls_skip_verify=true"))
                .isEqualTo("webhook-https://host:443/********?insecure_tls_skip_verify=********");
    }

    @Test
    public void masksAParameterWithoutAValueAndAFragment() {
        assertThat(ChangefeedSinkUri.mask("kafka://broker:9093?sasl_password=a&" + SECRET + "&tls_enabled=true#" + SECRET))
                .isEqualTo("kafka://broker:9093?sasl_password=********&********&tls_enabled=********#********");
    }

    @Test
    public void masksTheHostsWhenTheUserInformationCanHoldASlash() {
        final String masked = ChangefeedSinkUri.mask("kafka://app:a/" + SECRET + "@broker:9093?x=1");

        assertThat(masked).isEqualTo("kafka://********/********?x=********");
        assertThat(ChangefeedSinkUri.mask(masked)).isEqualTo(masked);
    }

    @Test
    public void leavesAUriWithoutSecretsAsItIs() {
        assertThat(ChangefeedSinkUri.mask("kafka://broker:9092")).isEqualTo("kafka://broker:9092");
        assertThat(ChangefeedSinkUri.mask("kafka://broker:9092/")).isEqualTo("kafka://broker:9092/");
        assertThat(ChangefeedSinkUri.mask("")).isEmpty();
        assertThat(ChangefeedSinkUri.mask(null)).isNull();
    }

    @Test
    public void maskingAMaskedUriChangesNothing() {
        assertThat(ChangefeedSinkUri.mask(MASKED)).isEqualTo(MASKED);
        assertThat(ChangefeedSinkUri.mask("webhook-https://********@host:443/********?a=********")).isEqualTo("webhook-https://********@host:443/********?a=********");
    }

    @Test
    public void redactsTheUriOfAStatement() {
        final String statement = "CREATE CHANGEFEED FOR TABLE \"db\".\"public\".\"t\" INTO '" + URI + "&topic_prefix=p.' WITH full_table_name, updated";

        assertThat(ChangefeedSinkUri.redact(statement))
                .isEqualTo("CREATE CHANGEFEED FOR TABLE \"db\".\"public\".\"t\" INTO '" + MASKED + "&topic_prefix=********' WITH full_table_name, updated");
    }

    @Test
    public void redactsAUriWithAQuoteInAStatement() {
        final String statement = "CREATE CHANGEFEED FOR TABLE t INTO 'kafka://broker:9093?sasl_password=a''" + SECRET + "' WITH resolved = '5s'";

        assertThat(ChangefeedSinkUri.redact(statement))
                .isEqualTo("CREATE CHANGEFEED FOR TABLE t INTO 'kafka://broker:9093?sasl_password=********' WITH resolved = '5s'");
    }

    @Test
    public void redactsAStatementWithALongUri() {
        // The connector adds the content of the sink TLS files to the URI, so the literal can be long.
        final String content = "QUJDREVGR0hJSktMTU5PUA".repeat(20_000);
        final String statement = "CREATE CHANGEFEED FOR TABLE t INTO 'kafka://broker:9093?ca_cert=" + content + "&tls_enabled=true' WITH updated";

        assertThat(ChangefeedSinkUri.redact(statement))
                .isEqualTo("CREATE CHANGEFEED FOR TABLE t INTO 'kafka://broker:9093?ca_cert=********&tls_enabled=********' WITH updated");
    }

    @Test
    public void redactsAStatementThatIsCutOff() {
        assertThat(ChangefeedSinkUri.redact("source SQL: CREATE CHANGEFEED FOR TABLE t INTO 'kafka://broker:9093?sasl_password=" + SECRET))
                .isEqualTo("source SQL: CREATE CHANGEFEED FOR TABLE t INTO 'kafka://broker:9093?sasl_password=********");
        assertThat(ChangefeedSinkUri.redact("two statements INTO 'kafka://a:1?x=" + SECRET + "' and INTO 'kafka://b:2?y=" + SECRET + "'"))
                .isEqualTo("two statements INTO 'kafka://a:1?x=********' and INTO 'kafka://b:2?y=********'");
    }

    @Test
    public void redactsAKnownUriOutsideOfAStatement() {
        assertThat(ChangefeedSinkUri.redact("ERROR: parse \"" + URI + "\": invalid port", null, URI))
                .isEqualTo("ERROR: parse \"" + MASKED + "\": invalid port");
    }

    @Test
    public void redactsAUriThatCockroachDBQuotes() {
        // CockroachDB reports a URI that it cannot parse in a quoted form, with a line break as two characters.
        final String message = "ERROR: parse \"" + URI + "\\n&topic_prefix=p.\": net/url: invalid control character in URL";

        assertThat(ChangefeedSinkUri.redact(message, URI + "\n&topic_prefix=p.", URI + "\n"))
                .isEqualTo("ERROR: parse \"" + MASKED + "&topic_prefix=********\": net/url: invalid control character in URL");
    }

    @Test
    public void redactsAQuotedUriWithAnEscapedQuote() {
        assertThat(ChangefeedSinkUri.redact("parse \"kafka://broker:9093?sasl_password=a\\\"" + SECRET + "&x=1\": invalid", "kafka://broker:9093?x=2"))
                .isEqualTo("parse \"kafka://broker:9093?sasl_password=********&x=********\": invalid");
    }

    @Test
    public void redactsAUriThatIsNotQuoted() {
        assertThat(ChangefeedSinkUri.redact("sink kafka://broker:9093?sasl_password=" + SECRET + "%0A refused", "kafka://broker:9093?sasl_password=" + SECRET + "\n"))
                .isEqualTo("sink kafka://broker:9093?sasl_password=******** refused");
    }

    @Test
    public void leavesATextWithoutAUriOfTheSinkAsItIs() {
        final String text = "ERROR: relation \"t\" does not exist, see https://www.cockroachlabs.com/docs/ for the 'kafka' sink";

        assertThat(ChangefeedSinkUri.redact(text, URI)).isEqualTo(text);
    }

    @Test
    public void redactsTheLongerOfTwoKnownUrisFirst() {
        final String sent = URI + "&client_key=QUJDREVG&topic_prefix=p.";

        assertThat(ChangefeedSinkUri.redact("sink " + sent + " refused", URI, sent))
                .isEqualTo("sink " + MASKED + "&client_key=********&topic_prefix=******** refused");
    }

    @Test
    public void copiesAFailureThatCarriesTheUri() {
        final SQLException cause = new SQLException("An I/O error occurred", "08006");
        final SQLException failure = new SQLException("ERROR: at or near \"garbage\": syntax error\n  Detail: source SQL:\n"
                + "CREATE CHANGEFEED FOR TABLE t INTO '" + URI + "' WITH garbage", "42601", 7, cause);
        failure.setNextException(new SQLException("next " + URI, "XX000"));

        final SQLException redacted = ChangefeedSinkUri.redact(failure, URI);

        assertThat((Throwable) redacted).isNotSameAs(failure);
        assertThat(redacted.getSQLState()).isEqualTo("42601");
        assertThat(redacted.getErrorCode()).isEqualTo(7);
        assertThat(redacted.getMessage()).contains("syntax error", MASKED).doesNotContain(SECRET);
        assertThat(redacted.getCause()).isSameAs(cause);
        assertThat(redacted.getNextException().getMessage()).isEqualTo("next " + MASKED);
        assertThat(redacted.getNextException().getSQLState()).isEqualTo("XX000");
        assertThat(redacted.getStackTrace()).isEqualTo(failure.getStackTrace());
    }

    @Test
    public void dropsACauseThatCarriesTheUri() {
        final SQLException failure = new SQLException("failed: INTO '" + URI + "'", "42601", new IllegalStateException("statement INTO '" + URI + "'"));

        assertThat(ChangefeedSinkUri.redact(failure, URI).getCause()).isNull();
    }

    @Test
    public void keepsAFailureWithoutTheUri() {
        final SQLException failure = new SQLException("ERROR: unable to dial: no such host", "XXUUU");

        assertThat((Throwable) ChangefeedSinkUri.redact(failure, URI)).isSameAs(failure);
    }

    @Test
    public void takesTheBrokersOfTheUriForTheConsumer() {
        assertThat(ChangefeedSinkUri.bootstrapServers("kafka://broker:9092")).isEqualTo("broker:9092");
        assertThat(ChangefeedSinkUri.bootstrapServers(URI)).isEqualTo("broker-1:9093,broker-2:9093");
        assertThat(ChangefeedSinkUri.bootstrapServers("kafka://app:" + SECRET + "@broker:9093/?tls_enabled=true")).isEqualTo("broker:9093");
        assertThat(ChangefeedSinkUri.bootstrapServers("SASL_SSL://broker:9093")).isEqualTo("broker:9093");
        assertThat(ChangefeedSinkUri.bootstrapServers("kafka://[::1]:9092?tls_enabled=true")).isEqualTo("[::1]:9092");
        assertThat(ChangefeedSinkUri.bootstrapServers("confluent-cloud://pkc-1:9092?api_key=k&api_secret=" + SECRET)).isEqualTo("pkc-1:9092");
        assertThat(ChangefeedSinkUri.bootstrapServers("broker:9092")).isEqualTo("broker:9092");
    }
}
