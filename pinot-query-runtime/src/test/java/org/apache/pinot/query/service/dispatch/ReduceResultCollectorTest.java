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
package org.apache.pinot.query.service.dispatch;

import java.math.BigDecimal;
import java.sql.Timestamp;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


public class ReduceResultCollectorTest {

  @Test
  public void testUnboundedCollectsEverything() {
    ReduceResultCollector collector = new ReduceResultCollector(1, null, null);
    for (int i = 0; i < 1000; i++) {
      assertTrue(collector.canAddRow());
      assertTrue(collector.addRow(new Object[]{i}));
    }
    assertFalse(collector.isLimitExceeded());
    assertEquals(collector.getRows().size(), 1000);
    assertNull(collector.getLimitException());
  }

  @Test
  public void testRowLimitAllowsExactlyTheLimit() {
    ReduceResultCollector collector = new ReduceResultCollector(1, 3, null);
    for (int i = 0; i < 3; i++) {
      assertTrue(collector.canAddRow());
      assertTrue(collector.addRow(new Object[]{i}));
    }
    assertFalse(collector.isLimitExceeded());
    assertFalse(collector.canAddRow());
    assertTrue(collector.isLimitExceeded());
    assertEquals(collector.getRows().size(), 3);
    assertEquals(collector.getLimitErrorCode(), QueryErrorCode.RESULT_ROW_LIMIT_EXCEEDED);
    assertEquals(collector.getLimitException().getErrorCode(), QueryErrorCode.RESULT_ROW_LIMIT_EXCEEDED.getId());
  }

  @Test
  public void testByteLimitRejectsTheOffendingRowBeforeStoringIt() {
    long oneRow = ReduceResultCollector.VALUE_OVERHEAD_BYTES + ReduceResultCollector.REFERENCE_BYTES
        + ReduceResultCollector.estimateValueBytes("abcd");
    ReduceResultCollector collector = new ReduceResultCollector(1, null, oneRow * 2 + 1);
    assertTrue(collector.addRow(new Object[]{"abcd"}));
    assertTrue(collector.addRow(new Object[]{"abcd"}));
    assertFalse(collector.addRow(new Object[]{"abcd"}));
    assertEquals(collector.getRows().size(), 2);
    assertEquals(collector.getLimitErrorCode(), QueryErrorCode.RESULT_SIZE_LIMIT_EXCEEDED);
    // Once exceeded no more rows are accepted
    assertFalse(collector.canAddRow());
  }

  @Test
  public void testSingleHugeValueIsRejectedByByteLimit() {
    ReduceResultCollector collector = new ReduceResultCollector(1, null, 1024L);
    assertFalse(collector.addRow(new Object[]{"x".repeat(1_000_000)}));
    assertTrue(collector.getRows().isEmpty());
    assertTrue(collector.isLimitExceeded());
  }

  @Test
  public void testValueSizeEstimates() {
    int overhead = ReduceResultCollector.VALUE_OVERHEAD_BYTES;
    assertEquals(ReduceResultCollector.estimateValueBytes(1), overhead + 4);
    assertEquals(ReduceResultCollector.estimateValueBytes(1L), overhead + 8);
    assertEquals(ReduceResultCollector.estimateValueBytes(new Timestamp(0)), overhead + 8);
    assertEquals(ReduceResultCollector.estimateValueBytes("abc"), overhead + 6);
    assertEquals(ReduceResultCollector.estimateValueBytes(new byte[10]), overhead + 10);
    assertEquals(ReduceResultCollector.estimateValueBytes(new int[]{1, 2}), overhead + 8);
    assertEquals(ReduceResultCollector.estimateValueBytes(new double[]{1, 2}), overhead + 16);
    assertTrue(ReduceResultCollector.estimateValueBytes(new BigDecimal("123456789.123")) > overhead);
    assertEquals(ReduceResultCollector.estimateValueBytes(new String[]{"a", "bc"}),
        overhead + 2 * ReduceResultCollector.REFERENCE_BYTES + (overhead + 2) + (overhead + 4));
  }

  @Test
  public void testNullsAreFreeInTheEstimate() {
    ReduceResultCollector collector = new ReduceResultCollector(2, null, 100L);
    // 16 (row) + 2 * 8 (references) = 32 bytes with all-null values
    for (int i = 0; i < 3; i++) {
      assertTrue(collector.addRow(new Object[]{null, null}));
    }
    assertFalse(collector.addRow(new Object[]{null, null}));
  }
}
