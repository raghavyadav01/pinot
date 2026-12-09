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
package org.apache.pinot.segment.local.recordtransformer.enricher.clp;

import java.util.List;
import java.util.Map;
import org.apache.pinot.segment.local.utils.LogCapture;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.sql.parsers.rewriter.ClpRewriter;
import org.testng.annotations.Test;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


public class CLPEncodingEnricherTest {

  /// A value that cannot be encoded is logged by field name and type only, never the value.
  @Test
  public void testFailureLogLeavesOutTheValue()
      throws Exception {
    CLPEncodingEnricher enricher =
        new CLPEncodingEnricher(JsonUtils.objectToJsonNode(Map.of("fields", List.of("msg"))));
    GenericRow row = new GenericRow();
    row.putValue("msg", 987654321L);
    try (LogCapture logCapture = new LogCapture(CLPEncodingEnricher.class.getName())) {
      enricher.enrich(row);
      String output = logCapture.getOutput();
      assertTrue(output.contains("Can't encode value of type Long with CLP. name: 'msg'"), output);
      assertFalse(output.contains("987654321"), output);
    }
    assertNull(row.getValue("msg" + ClpRewriter.LOGTYPE_COLUMN_SUFFIX));
  }
}
