/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb;

import io.debezium.data.ValueWrapper;

/**
 * The value of a column that bounds the chunks of an incremental snapshot, in the two forms in which the
 * snapshot needs it: as a changefeed event carries it, from which the record and its key are built, and as the
 * JDBC driver returned it, which the query for the next chunk gets as its lower bound.
 *
 * @author Virag Tripathi
 */
public final class SnapshotKeyValue implements ValueWrapper<Object> {

    private final Object changefeedValue;
    private final Object jdbcValue;

    public SnapshotKeyValue(Object changefeedValue, Object jdbcValue) {
        this.changefeedValue = changefeedValue;
        this.jdbcValue = jdbcValue;
    }

    /** The value as the connector reads it from a changefeed event. */
    public Object changefeedValue() {
        return changefeedValue;
    }

    /** The value as the JDBC driver returned it. */
    @Override
    public Object getWrappedValue() {
        return jdbcValue;
    }

    @Override
    public String toString() {
        return String.valueOf(changefeedValue);
    }
}
