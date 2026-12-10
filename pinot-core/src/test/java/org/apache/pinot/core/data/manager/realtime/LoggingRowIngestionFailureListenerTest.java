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
package org.apache.pinot.core.data.manager.realtime;

import org.apache.pinot.segment.local.utils.LogCapture;
import org.apache.pinot.spi.ingestion.RowIngestionException;
import org.testng.annotations.Test;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


public class LoggingRowIngestionFailureListenerTest {

  @Test
  public void testLogsOneLineWithTheRowCoordinates() {
    RowIngestionException failure =
        new RowIngestionException(RowIngestionException.Stage.INDEX, "FORWARD_INDEX_FAILED", "myTable_REALTIME", 3,
            "42", "col", new IllegalStateException("row content"));
    try (LogCapture logCapture = new LogCapture(LoggingRowIngestionFailureListener.class.getName())) {
      new LoggingRowIngestionFailureListener().onRowFailure(failure);
      String output = logCapture.getOutput();
      assertTrue(output.contains("Consumer stopped on a row failure: Row ingestion failure [stage=INDEX, "
          + "code=FORWARD_INDEX_FAILED, table=myTable_REALTIME, partition=3, offset=42, column=col]\n"), output);
      assertFalse(output.contains("row content"), output);
    }
  }
}
