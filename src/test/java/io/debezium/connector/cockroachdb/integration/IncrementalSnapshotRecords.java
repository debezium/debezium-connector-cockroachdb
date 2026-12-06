/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.cockroachdb.integration;

import java.util.ArrayList;
import java.util.List;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

/**
 * The records of the rows that an incremental snapshot has emitted, among the records that a test has polled.
 * The tables of these tests have the primary key {@code id INT8}.
 *
 * @author Virag Tripathi
 */
final class IncrementalSnapshotRecords {

    private IncrementalSnapshotRecords() {
    }

    /** The ids of the rows of the table that an incremental snapshot has emitted, in the order of their records. */
    static List<Long> ids(List<SourceRecord> records, String table) {
        final List<Long> ids = new ArrayList<>();
        for (SourceRecord record : records) {
            if (isRow(record, table)) {
                ids.add(((Struct) record.value()).getStruct("after").getInt64("id"));
            }
        }
        return ids;
    }

    /**
     * The place among the records of the row that an incremental snapshot of the table has emitted as its
     * n-th row, or -1 when it has emitted fewer rows.
     */
    static int indexOf(List<SourceRecord> records, String table, int number) {
        int found = 0;
        for (int i = 0; i < records.size(); i++) {
            if (isRow(records.get(i), table) && ++found == number) {
                return i;
            }
        }
        return -1;
    }

    /** Whether the record is a row of the table that an incremental snapshot has emitted. */
    static boolean isRow(SourceRecord record, String table) {
        if (!record.topic().endsWith("." + table) || !(record.value() instanceof Struct)) {
            return false;
        }
        final Struct value = (Struct) record.value();
        return value.schema().field("source") != null && "incremental".equals(value.getStruct("source").getString("snapshot"));
    }
}
