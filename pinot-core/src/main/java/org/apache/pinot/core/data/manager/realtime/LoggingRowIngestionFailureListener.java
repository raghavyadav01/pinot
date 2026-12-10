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

import org.apache.pinot.spi.ingestion.RowIngestionException;
import org.apache.pinot.spi.ingestion.RowIngestionFailureListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Reference [RowIngestionFailureListener] that logs every consumer stop on a row failure as one ERROR line under its
/// own logger name, so that a log-based alert (or a log appender routed to a pager) can match these stops without
/// parsing the consumer logs. The line is the message of the [RowIngestionException]: the table, partition, offset,
/// column, stage and error code of the failed row, never row content.
///
/// Enable it with `pinot.server.instance.row.ingestion.failure.listener.class` set to this class name.
///
/// This class is stateless and thread-safe.
public class LoggingRowIngestionFailureListener implements RowIngestionFailureListener {
  private static final Logger LOGGER = LoggerFactory.getLogger(LoggingRowIngestionFailureListener.class);

  @Override
  public void onRowFailure(RowIngestionException failure) {
    LOGGER.error("Consumer stopped on a row failure: {}", failure.getMessage());
  }
}
