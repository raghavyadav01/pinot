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
package org.apache.pinot.integration.tests;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.File;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.core.query.executor.ServerQueryExecutorV1Impl;
import org.apache.pinot.core.query.serving.SegmentServingGate;
import org.apache.pinot.core.query.serving.ServingDeniedException;
import org.apache.pinot.core.query.serving.ServingToken;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.util.TestUtils;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// Runs both query engines end to end against a server with a segment serving gate, and checks that the acks of the
/// gate reach the `servingAcks` field of the broker response, and that a denial reaches the client.
public class SegmentServingGateIntegrationTest extends BaseClusterIntegrationTest {
  private static final String PHYSICAL_TABLE_NAME = DEFAULT_TABLE_NAME + "_OFFLINE";

  /// Acks every scan with a unique ack (`<table>:<nonce>[:cutShort]`), or denies every scan when `_denyReason` is set.
  public static class AckingServingGate implements SegmentServingGate {
    static final AtomicLong NONCE = new AtomicLong();
    @Nullable
    static volatile String _denyReason;

    @Override
    public ServingToken checkAdmission(String tableNameWithType, List<String> requestedSegments,
        List<IndexSegment> acquiredSegments, long requestId, long requestArrivalTimeMs)
        throws ServingDeniedException {
      String denyReason = _denyReason;
      if (denyReason != null) {
        throw new ServingDeniedException(denyReason);
      }
      return new Token(tableNameWithType + ":" + NONCE.incrementAndGet());
    }

    @Override
    public String ack(ServingToken token, boolean cutShort) {
      return ((Token) token)._ack + (cutShort ? ":cutShort" : "");
    }
  }

  private static class Token implements ServingToken {
    final String _ack;

    Token(String ack) {
      _ack = ack;
    }
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    TestUtils.ensureDirectoriesExistAndEmpty(_tempDir, _segmentDir, _tarDir);
    startZk();
    startController();
    startBroker();
    startServer();

    Schema schema = createSchema();
    addSchema(schema);
    TableConfig tableConfig = createOfflineTableConfig();
    addTableConfig(tableConfig);
    List<File> avroFiles = unpackAvroData(_tempDir);
    ClusterIntegrationTestUtils.buildSegmentsFromAvro(avroFiles, tableConfig, schema, 0, _segmentDir, _tarDir);
    uploadSegments(getTableName(), _tarDir);
    waitForAllDocsLoaded(600_000L);
  }

  @Override
  protected void overrideServerConf(PinotConfiguration serverConf) {
    serverConf.setProperty(CommonConstants.Server.QUERY_EXECUTOR_CONFIG_PREFIX + "."
        + ServerQueryExecutorV1Impl.SERVING_GATE_CLASS, AckingServingGate.class.getName());
  }

  @BeforeMethod
  public void resetGate() {
    AckingServingGate._denyReason = null;
  }

  @AfterClass
  public void tearDown()
      throws Exception {
    dropOfflineTable(DEFAULT_TABLE_NAME);
    stopServer();
    stopBroker();
    stopController();
    stopZk();
    FileUtils.deleteDirectory(_tempDir);
  }

  @DataProvider
  public Object[][] bothEngines() {
    return new Object[][]{{false}, {true}};
  }

  /// One server holds every segment, so a query reads the table in one scan and gets one ack.
  @Test(dataProvider = "bothEngines")
  public void testAggregationIsAcked(boolean useMultiStageQueryEngine)
      throws Exception {
    setUseMultiStageQueryEngine(useMultiStageQueryEngine);
    JsonNode response = postQuery("SELECT COUNT(*) FROM " + DEFAULT_TABLE_NAME);
    assertTrue(response.path("exceptions").isEmpty(), response.toString());
    assertEquals(response.path("resultTable").path("rows").get(0).get(0).asLong(), getCountStarResult());
    assertEquals(acks(response).size(), 1, response.toString());
    assertTrue(acks(response).iterator().next().startsWith(PHYSICAL_TABLE_NAME + ":"), response.toString());
  }

  /// A multi-stage self-join reads the table in two leaf stages: one ack each. A LIMIT query is acked whether its leaf
  /// ran to the end or was cut short.
  @Test
  public void testMultiStageLeafStagesAreAcked()
      throws Exception {
    setUseMultiStageQueryEngine(true);
    JsonNode join = postQuery("SELECT COUNT(*) FROM " + DEFAULT_TABLE_NAME + " a JOIN " + DEFAULT_TABLE_NAME
        + " b ON a.DaysSinceEpoch = b.DaysSinceEpoch WHERE a.Carrier = 'AA' AND b.Carrier = 'DL'");
    assertTrue(join.path("exceptions").isEmpty(), join.toString());
    assertEquals(acks(join).size(), 2, join.toString());

    JsonNode limit = postQuery("SELECT Carrier FROM " + DEFAULT_TABLE_NAME + " LIMIT 5");
    assertTrue(limit.path("exceptions").isEmpty(), limit.toString());
    assertEquals(limit.path("resultTable").path("rows").size(), 5, limit.toString());
    assertEquals(acks(limit).size(), 1, limit.toString());
  }

  /// A denied scan returns no rows and no ack, and the client gets the SERVING_DENIED error with the gate's message.
  @Test(dataProvider = "bothEngines")
  public void testDenialReachesClient(boolean useMultiStageQueryEngine)
      throws Exception {
    setUseMultiStageQueryEngine(useMultiStageQueryEngine);
    AckingServingGate._denyReason = "TEST_DENIAL: partition paused";
    JsonNode response = postQuery("SELECT COUNT(*) FROM " + DEFAULT_TABLE_NAME);
    JsonNode exceptions = response.path("exceptions");
    assertFalse(exceptions.isEmpty(), response.toString());
    assertEquals(exceptions.get(0).path("errorCode").asInt(), QueryErrorCode.SERVING_DENIED.getId(),
        response.toString());
    assertTrue(exceptions.get(0).path("message").asText().contains("TEST_DENIAL: partition paused"),
        response.toString());
    assertTrue(acks(response).isEmpty(), response.toString());
  }

  private static Set<String> acks(JsonNode response) {
    Set<String> acks = new HashSet<>();
    response.path("servingAcks").forEach(ack -> acks.add(ack.asText()));
    return acks;
  }
}
