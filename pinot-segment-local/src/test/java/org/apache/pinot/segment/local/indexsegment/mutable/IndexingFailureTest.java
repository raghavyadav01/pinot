/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pinot.segment.local.indexsegment.mutable;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.partition.function.ModuloPartitionFunction;
import org.apache.pinot.segment.local.PinotBuffersAfterMethodCheckRule;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.local.upsert.PartitionUpsertMetadataManager;
import org.apache.pinot.segment.local.upsert.TableUpsertMetadataManagerFactory;
import org.apache.pinot.segment.spi.index.reader.JsonIndexReader;
import org.apache.pinot.spi.config.table.JsonIndexConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.stream.StreamMessageMetadata;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.matches;
import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class IndexingFailureTest implements PinotBuffersAfterMethodCheckRule {
  private static final String TABLE_NAME = "testTable";
  private static final String INT_COL = "int_col";
  private static final String STRING_COL = "string_col";
  private static final String JSON_COL = "json_col";
  private static final StreamMessageMetadata METADATA = mock(StreamMessageMetadata.class);

  private static final String SECRET = "s3cr3t-row-content-4d1e";

  private Schema _schema;
  private MutableSegmentImpl _mutableSegment;
  private ServerMetrics _serverMetrics;

  @BeforeMethod
  public void setup() {
    _schema = new Schema.SchemaBuilder().addSingleValueDimension(INT_COL, FieldSpec.DataType.INT)
        .addSingleValueDimension(STRING_COL, FieldSpec.DataType.STRING)
        .addSingleValueDimension(JSON_COL, FieldSpec.DataType.JSON)
        .setSchemaName(TABLE_NAME)
        .build();
    _serverMetrics = mock(ServerMetrics.class);
    _mutableSegment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(_schema, Set.of(), Set.of(),
            new HashSet<>(Arrays.asList(INT_COL, STRING_COL)),
            Map.of(JSON_COL, new JsonIndexConfig()), _serverMetrics);
  }

  @AfterMethod
  public void tearDown() {
    _mutableSegment.destroy();
  }

  private MutableSegmentImpl createFailOnRowErrorSegment(boolean redactRowsInLogs) {
    return MutableSegmentImplTestUtils.createMutableSegmentImpl(_schema, Set.of(INT_COL, STRING_COL),
        Map.of(JSON_COL, new JsonIndexConfig()), _serverMetrics, true, redactRowsInLogs);
  }

  private static GenericRow row(int intValue, String stringValue, String jsonValue) {
    GenericRow row = new GenericRow();
    row.putValue(INT_COL, intValue);
    row.putValue(STRING_COL, stringValue);
    row.putValue(JSON_COL, jsonValue);
    return row;
  }

  @Test
  public void testIndexFailureThrowsTypedWhenFailOnRowError()
      throws IOException {
    MutableSegmentImpl mutableSegment = createFailOnRowErrorSegment(false);
    try {
      mutableSegment.index(row(0, "a", "{\"valid\": \"json\"}"), METADATA);
      RowIndexingException e = expectThrows(RowIndexingException.class,
          () -> mutableSegment.index(row(1, "b", "{\"truncatedJson..."), METADATA));
      assertEquals(e.getColumn(), JSON_COL);
      assertEquals(e.getErrorCode(), "JSON_INDEX_FAILED");
      assertNotNull(e.getCause());
      // The failed row is never counted, so it never becomes visible to queries
      assertEquals(mutableSegment.getNumDocsIndexed(), 1);
    } finally {
      mutableSegment.destroy();
    }
  }

  @Test
  public void testDictionaryNullValueThrowsTypedWhenFailOnRowError()
      throws IOException {
    MutableSegmentImpl mutableSegment = createFailOnRowErrorSegment(false);
    try {
      GenericRow nullStringRow = row(0, null, "{\"valid\": \"json\"}");
      nullStringRow.addNullValueField(STRING_COL);
      RowIndexingException e =
          expectThrows(RowIndexingException.class, () -> mutableSegment.index(nullStringRow, METADATA));
      assertEquals(e.getColumn(), STRING_COL);
      assertEquals(e.getErrorCode(), "DICTIONARY_NULL_VALUE");
      assertEquals(mutableSegment.getNumDocsIndexed(), 0);
    } finally {
      mutableSegment.destroy();
    }
  }

  /// With upsert consistency mode SYNC the row is indexed before the primary key metadata is updated, so a row that
  /// fails to index leaves the key on its previous document.
  @Test
  public void testUpsertIndexFailureLeavesPrimaryKeyMetadataUntouched()
      throws IOException {
    String timeCol = "ts";
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension(INT_COL, FieldSpec.DataType.INT)
        .addSingleValueDimension(JSON_COL, FieldSpec.DataType.JSON)
        .addDateTime(timeCol, FieldSpec.DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .setPrimaryKeyColumns(List.of(INT_COL))
        .build();
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setConsistencyMode(UpsertConfig.ConsistencyMode.SYNC);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(timeCol)
        .setUpsertConfig(upsertConfig)
        .build();
    PartitionUpsertMetadataManager partitionUpsertMetadataManager =
        TableUpsertMetadataManagerFactory.create(new PinotConfiguration(), tableConfig, schema,
            mock(TableDataManager.class), null).getOrCreatePartitionManager(0);
    MutableSegmentImpl mutableSegment = MutableSegmentImplTestUtils.createFailOnRowErrorUpsertSegment(schema,
        Map.of(JSON_COL, new JsonIndexConfig()), timeCol, partitionUpsertMetadataManager);
    try {
      GenericRow validRow = new GenericRow();
      validRow.putValue(INT_COL, 1);
      validRow.putValue(JSON_COL, "{\"valid\": \"json\"}");
      validRow.putValue(timeCol, 1000L);
      mutableSegment.index(validRow, METADATA);

      GenericRow failingRow = new GenericRow();
      failingRow.putValue(INT_COL, 1);
      failingRow.putValue(JSON_COL, "{\"truncatedJson...");
      failingRow.putValue(timeCol, 2000L);
      expectThrows(RowIndexingException.class, () -> mutableSegment.index(failingRow, METADATA));

      // The key still points at the first document, which stays valid; the failed row never became a document
      assertEquals(mutableSegment.getNumDocsIndexed(), 1);
      assertEquals(mutableSegment.getValidDocIds().getMutableRoaringBitmap().toArray(), new int[]{0});
    } finally {
      mutableSegment.destroy();
      partitionUpsertMetadataManager.stop();
      partitionUpsertMetadataManager.close();
    }
  }

  /// With redactRowsInLogs, a skipped indexing failure is logged by exception class name only, and a mismatched
  /// partition is logged without the partition column value.
  @Test
  public void testRedactedLogsCarryNoRowContent()
      throws IOException {
    MutableSegmentImpl mutableSegment = MutableSegmentImplTestUtils.createMutableSegmentImpl(_schema,
        Set.of(INT_COL, STRING_COL), Map.of(JSON_COL, new JsonIndexConfig()), _serverMetrics, false, true);
    int secretPartitionValue = 987654321;
    MutableSegmentImpl partitionedSegment = MutableSegmentImplTestUtils.createMutableSegmentImpl(_schema, INT_COL,
        new ModuloPartitionFunction(2, null), 0, false, true);
    try (LogCapture logCapture = new LogCapture()) {
      mutableSegment.index(row(1, "b", "{\"" + SECRET + "\": tru"), METADATA);
      partitionedSegment.index(row(secretPartitionValue, "c", "{}"), METADATA);

      String output = logCapture.getOutput();
      assertTrue(output.contains("Failed to index value for column: " + JSON_COL), output);
      assertTrue(output.contains("details redacted"), output);
      assertTrue(output.contains("Found new partition: 1 from partition column: " + INT_COL), output);
      assertFalse(output.contains(SECRET), output);
      assertFalse(output.contains(Integer.toString(secretPartitionValue)), output);
    } finally {
      mutableSegment.destroy();
      partitionedSegment.destroy();
    }
  }

  /// Captures the formatted messages and stack traces logged under `org.apache.pinot` while open.
  private static class LogCapture implements AutoCloseable {
    private static final String LOGGER_NAME = "org.apache.pinot";
    private final StringBuffer _output = new StringBuffer();
    private final AbstractAppender _appender;

    LogCapture() {
      _appender = new AbstractAppender("indexingFailureLogCapture-" + System.nanoTime(), null, null, true,
          Property.EMPTY_ARRAY) {
        @Override
        public void append(LogEvent event) {
          _output.append(event.getMessage().getFormattedMessage()).append('\n');
          if (event.getThrown() != null) {
            _output.append(ExceptionUtils.getStackTrace(event.getThrown())).append('\n');
          }
        }
      };
      _appender.start();
      LoggerContext context = (LoggerContext) LogManager.getContext(false);
      LoggerConfig loggerConfig = context.getConfiguration().getLoggerConfig(LOGGER_NAME);
      loggerConfig.addAppender(_appender, Level.ALL, null);
      context.updateLoggers();
    }

    String getOutput() {
      return _output.toString();
    }

    @Override
    public void close() {
      LoggerContext context = (LoggerContext) LogManager.getContext(false);
      context.getConfiguration().getLoggerConfig(LOGGER_NAME).removeAppender(_appender.getName());
      context.updateLoggers();
      _appender.stop();
    }
  }

  @Test
  public void testIndexingFailures()
      throws IOException {
    GenericRow goodRow = new GenericRow();
    goodRow.putValue(INT_COL, 0);
    goodRow.putValue(STRING_COL, "a");
    goodRow.putValue(JSON_COL, "{\"valid\": \"json\"}");
    _mutableSegment.index(goodRow, METADATA);
    assertEquals(_mutableSegment.getNumDocsIndexed(), 1);
    assertEquals(_mutableSegment.getDataSource(INT_COL).getInvertedIndex().getDocIds(0),
        ImmutableRoaringBitmap.bitmapOf(0));
    assertEquals(_mutableSegment.getDataSource(STRING_COL).getInvertedIndex().getDocIds(0),
        ImmutableRoaringBitmap.bitmapOf(0));
    assertEquals(_mutableSegment.getDataSource(JSON_COL).getJsonIndex().getMatchingDocIds("valid = 'json'"),
        ImmutableRoaringBitmap.bitmapOf(0));
    verify(_serverMetrics, never()).addMeteredTableValue(matches("indexingError$"), eq(ServerMeter.INDEXING_FAILURES),
        anyLong());
    reset(_serverMetrics);

    GenericRow badRow = new GenericRow();
    badRow.putValue(INT_COL, 0);
    badRow.putValue(STRING_COL, "b");
    badRow.putValue(JSON_COL, "{\"truncatedJson...");
    _mutableSegment.index(badRow, METADATA);
    assertEquals(_mutableSegment.getNumDocsIndexed(), 2);
    assertEquals(_mutableSegment.getDataSource(INT_COL).getInvertedIndex().getDocIds(0),
        ImmutableRoaringBitmap.bitmapOf(0, 1));
    assertEquals(_mutableSegment.getDataSource(STRING_COL).getInvertedIndex().getDocIds(1),
        ImmutableRoaringBitmap.bitmapOf(1));
    verify(_serverMetrics, times(1)).addMeteredTableValue(matches("-JSON-indexingError"),
        eq(ServerMeter.INDEXING_FAILURES), eq(1L));
    reset(_serverMetrics);

    GenericRow anotherGoodRow = new GenericRow();
    anotherGoodRow.putValue(INT_COL, 2);
    anotherGoodRow.putValue(STRING_COL, "c");
    anotherGoodRow.putValue(JSON_COL, "{\"valid\": \"json\"}");
    _mutableSegment.index(anotherGoodRow, METADATA);
    assertEquals(_mutableSegment.getNumDocsIndexed(), 3);
    assertEquals(_mutableSegment.getDataSource(INT_COL).getInvertedIndex().getDocIds(1),
        ImmutableRoaringBitmap.bitmapOf(2));
    assertEquals(_mutableSegment.getDataSource(STRING_COL).getInvertedIndex().getDocIds(2),
        ImmutableRoaringBitmap.bitmapOf(2));
    assertEquals(_mutableSegment.getDataSource(JSON_COL).getJsonIndex().getMatchingDocIds("valid = 'json'"),
        ImmutableRoaringBitmap.bitmapOf(0, 2));
    verify(_serverMetrics, never()).addMeteredTableValue(matches("indexingError$"), eq(ServerMeter.INDEXING_FAILURES),
        anyLong());
    reset(_serverMetrics);

    GenericRow nullStringRow = new GenericRow();
    nullStringRow.putValue(INT_COL, 0);
    nullStringRow.putValue(STRING_COL, null);
    nullStringRow.addNullValueField(STRING_COL);
    nullStringRow.putValue(JSON_COL, "{\"valid\": \"json\"}");
    _mutableSegment.index(nullStringRow, METADATA);
    assertEquals(_mutableSegment.getNumDocsIndexed(), 4);
    assertEquals(_mutableSegment.getDataSource(INT_COL).getInvertedIndex().getDocIds(0),
        ImmutableRoaringBitmap.bitmapOf(0, 1, 3));
    assertEquals(_mutableSegment.getDataSource(JSON_COL).getJsonIndex().getMatchingDocIds("valid = 'json'"),
        ImmutableRoaringBitmap.bitmapOf(0, 2, 3));
    assertTrue(_mutableSegment.getDataSource(STRING_COL).getNullValueVector().isNull(3));
    // null string value skipped
    verify(_serverMetrics, times(1)).addMeteredTableValue(matches("DICTIONARY-indexingError$"),
        eq(ServerMeter.INDEXING_FAILURES), eq(1L));
  }

  @Test
  public void testJsonIndexUsesParsedCache()
      throws IOException {
    GenericRow row = new GenericRow();
    row.putValue(INT_COL, 0);
    row.putValue(STRING_COL, "a");
    row.putValue(JSON_COL, "not valid json");
    row.putParsedJsonValue(JSON_COL, JsonUtils.stringToJsonNode("{\"cached\":\"value\"}"));

    _mutableSegment.index(row, METADATA);

    assertEquals(_mutableSegment.getDataSource(JSON_COL).getJsonIndex().getMatchingDocIds("cached = 'value'"),
        ImmutableRoaringBitmap.bitmapOf(0));
    verify(_serverMetrics, never()).addMeteredTableValue(matches("indexingError$"), eq(ServerMeter.INDEXING_FAILURES),
        anyLong());
  }

  @Test
  public void testJsonIndexUsesForwardValueForUnsupportedParsedCache()
      throws IOException {
    GenericRow row = new GenericRow();
    row.putValue(INT_COL, 0);
    row.putValue(STRING_COL, "a");
    row.putValue(JSON_COL, "{\"forward\":\"value\"}");
    // A Float leaf cannot be flattened directly, so the index flattens the forward value instead.
    row.putParsedJsonValue(JSON_COL, Map.of("cached", 0.5f));

    _mutableSegment.index(row, METADATA);

    JsonIndexReader jsonIndex = _mutableSegment.getDataSource(JSON_COL).getJsonIndex();
    assertEquals(jsonIndex.getMatchingDocIds("forward = 'value'"), ImmutableRoaringBitmap.bitmapOf(0));
    assertEquals(jsonIndex.getMatchingDocIds("cached = '0.5'"), ImmutableRoaringBitmap.bitmapOf());
    verify(_serverMetrics, never()).addMeteredTableValue(matches("indexingError$"), eq(ServerMeter.INDEXING_FAILURES),
        anyLong());
  }
}
