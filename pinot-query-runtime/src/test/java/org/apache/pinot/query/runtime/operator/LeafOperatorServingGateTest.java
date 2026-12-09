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
package org.apache.pinot.query.runtime.operator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.pinot.common.datatable.StatMap;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.request.InstanceRequest;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.core.query.executor.ServerQueryExecutorV1Impl;
import org.apache.pinot.core.query.request.ServerQueryRequest;
import org.apache.pinot.core.query.serving.SegmentServingGate;
import org.apache.pinot.core.query.serving.ServingToken;
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.apache.pinot.query.runtime.blocks.SuccessMseBlock;
import org.apache.pinot.query.testutils.MockInstanceDataManagerFactory;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.sql.parsers.CalciteSqlCompiler;
import org.apache.pinot.util.TestUtils;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;


/// Runs the leaf stage with a real single-stage query executor that has a serving gate, over a hybrid table (two
/// physical tables, so two scans).
public class LeafOperatorServingGateTest {
  private static final String RAW_TABLE_NAME = "tbl";
  private static final String OFFLINE_TABLE_NAME = RAW_TABLE_NAME + "_OFFLINE";
  private static final String REALTIME_TABLE_NAME = RAW_TABLE_NAME + "_REALTIME";
  private static final int NUM_SEGMENTS_PER_TABLE = 2;
  private static final int NUM_ROWS_PER_SEGMENT = 10;

  private final Map<String, List<String>> _segmentNames = new HashMap<>();
  private ServerQueryExecutorV1Impl _queryExecutor;
  private ExecutorService _executorService;

  /// Gate that acks each scan with a unique ack and records the acks. When `_blockEmissions` is set, every emission
  /// check but the first one waits until its thread is interrupted, like a slow scan.
  public static class TestServingGate implements SegmentServingGate {
    static final List<String> ACKS = Collections.synchronizedList(new ArrayList<>());
    static final AtomicInteger NUM_EMISSION_CHECKS = new AtomicInteger();
    static volatile boolean _blockEmissions;

    @Override
    public ServingToken checkAdmission(String tableNameWithType, List<String> requestedSegments,
        List<IndexSegment> acquiredSegments, long requestId, long requestArrivalTimeMs) {
      return new TableToken(tableNameWithType);
    }

    @Override
    public void checkEmit(ServingToken token) {
      if (_blockEmissions && NUM_EMISSION_CHECKS.incrementAndGet() > 1) {
        try {
          Thread.sleep(TimeUnit.MINUTES.toMillis(1));
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    }

    @Override
    public String ack(ServingToken token, boolean cutShort) {
      String ack = ((TableToken) token)._tableNameWithType + (cutShort ? ":cutShort" : ":complete");
      ACKS.add(ack);
      return ack;
    }
  }

  private static class TableToken implements ServingToken {
    final String _tableNameWithType;

    TableToken(String tableNameWithType) {
      _tableNameWithType = tableNameWithType;
    }
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension("col1", DataType.STRING)
        .build();
    MockInstanceDataManagerFactory factory = new MockInstanceDataManagerFactory("server");
    factory.registerTable(schema, RAW_TABLE_NAME);
    for (String tableNameWithType : List.of(OFFLINE_TABLE_NAME, REALTIME_TABLE_NAME)) {
      List<String> segmentNames = new ArrayList<>();
      for (int i = 0; i < NUM_SEGMENTS_PER_TABLE; i++) {
        List<GenericRow> rows = new ArrayList<>();
        for (int j = 0; j < NUM_ROWS_PER_SEGMENT; j++) {
          GenericRow row = new GenericRow();
          row.putValue("col1", "value" + j);
          rows.add(row);
        }
        segmentNames.add(factory.addSegment(tableNameWithType, rows).getSegmentName());
      }
      _segmentNames.put(tableNameWithType, segmentNames);
    }
    _queryExecutor = new ServerQueryExecutorV1Impl();
    _queryExecutor.init(
        new PinotConfiguration(Map.of(ServerQueryExecutorV1Impl.SERVING_GATE_CLASS, TestServingGate.class.getName())),
        factory.buildInstanceDataManager(), ServerMetrics.get());
    _queryExecutor.start();
    _executorService = QueryThreadContext.contextAwareExecutorService(Executors.newCachedThreadPool());
  }

  @AfterClass
  public void tearDown() {
    _queryExecutor.shutDown();
    _executorService.shutdownNow();
  }

  @BeforeMethod
  public void resetGate() {
    TestServingGate.ACKS.clear();
    TestServingGate.NUM_EMISSION_CHECKS.set(0);
    TestServingGate._blockEmissions = false;
  }

  private List<ServerQueryRequest> hybridRequests(String query) {
    List<ServerQueryRequest> requests = new ArrayList<>();
    for (String tableNameWithType : List.of(OFFLINE_TABLE_NAME, REALTIME_TABLE_NAME)) {
      InstanceRequest instanceRequest = new InstanceRequest(0L,
          CalciteSqlCompiler.compileToBrokerRequest(query.replace(RAW_TABLE_NAME, tableNameWithType)));
      instanceRequest.setSearchSegments(_segmentNames.get(tableNameWithType));
      requests.add(new ServerQueryRequest(instanceRequest, ServerMetrics.get(), System.currentTimeMillis(), true));
    }
    return requests;
  }

  /// An aggregation leaf that runs to the end carries one complete ack per scan.
  @Test
  public void testCompletedScansAreAcked() {
    DataSchema schema = new DataSchema(new String[]{"cnt"}, new DataSchema.ColumnDataType[]{
        DataSchema.ColumnDataType.LONG
    });
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      LeafOperator operator = new LeafOperator(OperatorTestUtil.getTracingContext(),
          hybridRequests("SELECT COUNT(*) FROM " + RAW_TABLE_NAME), schema, _queryExecutor, _executorService);
      long numRows = 0;
      MseBlock block = operator.nextBlock();
      while (!block.isEos()) {
        numRows += (long) ((MseBlock.Data) block).asRowHeap().getRows().get(0)[0];
        block = operator.nextBlock();
      }
      assertTrue(block.isSuccess(), block.toString());
      assertEquals(numRows, 2L * NUM_SEGMENTS_PER_TABLE * NUM_ROWS_PER_SEGMENT);
      StatMap<LeafOperator.StatKey> stats = operator.copyStatMaps();
      assertEquals(stats.getStringSet(LeafOperator.StatKey.SERVING_ACKS),
          Set.of(OFFLINE_TABLE_NAME + ":complete", REALTIME_TABLE_NAME + ":complete"));
      operator.close();
    }
  }

  /// A leaf stage terminated early while its scans are still running cancels them instead of waiting for them to end,
  /// and still reports their acks, as cut short.
  @Test(timeOut = 30_000)
  public void testEarlyTerminatedScansAreCancelledAndAckedAsCutShort() {
    TestServingGate._blockEmissions = true;
    DataSchema schema = new DataSchema(new String[]{"col1"}, new DataSchema.ColumnDataType[]{
        DataSchema.ColumnDataType.STRING
    });
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      LeafOperator operator = new LeafOperator(OperatorTestUtil.getTracingContext(),
          hybridRequests("SELECT col1 FROM " + RAW_TABLE_NAME + " LIMIT 1000"), schema, _queryExecutor,
          _executorService);
      // The first block passes the gate, the next ones wait in the gate
      assertTrue(operator.nextBlock() instanceof MseBlock.Data);

      operator.earlyTerminate();
      assertSame(operator.nextBlock(), SuccessMseBlock.INSTANCE);
      assertEquals(Set.copyOf(TestServingGate.ACKS),
          Set.of(OFFLINE_TABLE_NAME + ":cutShort", REALTIME_TABLE_NAME + ":cutShort"));
      assertEquals(operator.copyStatMaps().getStringSet(LeafOperator.StatKey.SERVING_ACKS),
          Set.of(OFFLINE_TABLE_NAME + ":cutShort", REALTIME_TABLE_NAME + ":cutShort"));
      operator.close();
    }
  }

  /// An aggregation leaf (one result block per scan, no streaming of rows) terminated early after it returned its first
  /// block: the scan that emitted its block and was stopped in its final check is acked as complete, the scan stopped
  /// before it could emit is acked as cut short, and both acks reach the stats before the end of stream.
  @Test(timeOut = 30_000)
  public void testEarlyTerminatedAggregationScansAreAcked() {
    TestServingGate._blockEmissions = true;
    DataSchema schema = new DataSchema(new String[]{"cnt"}, new DataSchema.ColumnDataType[]{
        DataSchema.ColumnDataType.LONG
    });
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      LeafOperator operator = new LeafOperator(OperatorTestUtil.getTracingContext(),
          hybridRequests("SELECT COUNT(*) FROM " + RAW_TABLE_NAME), schema, _queryExecutor, _executorService);
      // The first scan passes the gate with its only block, then waits in its final check; the other one waits in the
      // gate before it can emit. Terminate only once both wait, so that the first scan finished before it.
      MseBlock first = operator.nextBlock();
      assertTrue(first instanceof MseBlock.Data, first.toString());
      assertEquals((long) ((MseBlock.Data) first).asRowHeap().getRows().get(0)[0],
          (long) NUM_SEGMENTS_PER_TABLE * NUM_ROWS_PER_SEGMENT);
      TestUtils.waitForCondition(aVoid -> TestServingGate.NUM_EMISSION_CHECKS.get() == 3, 10L, 10_000L,
          "Scans did not reach the gate");

      operator.earlyTerminate();
      assertSame(operator.nextBlock(), SuccessMseBlock.INSTANCE);
      Set<String> acks = operator.copyStatMaps().getStringSet(LeafOperator.StatKey.SERVING_ACKS);
      assertEquals(acks, Set.copyOf(TestServingGate.ACKS));
      assertEquals(acks.size(), 2, acks.toString());
      assertEquals(acks.stream().map(ack -> ack.substring(0, ack.indexOf(':'))).collect(Collectors.toSet()),
          Set.of(OFFLINE_TABLE_NAME, REALTIME_TABLE_NAME));
      assertEquals(acks.stream().map(ack -> ack.substring(ack.indexOf(':') + 1)).sorted().collect(Collectors.toList()),
          List.of("complete", "cutShort"));
      operator.close();
    }
  }
}
