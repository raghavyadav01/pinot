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
package org.apache.pinot.spi.ingestion;

import org.apache.pinot.spi.env.PinotConfiguration;


/// Listener notified when a realtime consumer stops because of a row failure (see [RowIngestionException]), which
/// only happens for tables with `ingestionConfig.failOnRowError` enabled.
///
/// It lets a server react to a stopped partition right away, for example to page an operator, to record the failed
/// offset for a repair job, or to stop serving the partition from this replica, instead of polling segment error info.
///
/// A server creates one listener per realtime table when the instance config
/// `pinot.server.instance.row.ingestion.failure.listener.class` names an implementation, which must have a public
/// no-arg constructor. Lifecycle: [#init] once when the table data manager starts, [#onRowFailure] for every consumer
/// of the table that stops on a row failure, [#close] once when the table data manager shuts down, after its consumers
/// have stopped. The listener is created for every realtime table, including tables without `failOnRowError`, since
/// the table config can enable it without restarting the server; for those tables it is never notified.
///
/// `LoggingRowIngestionFailureListener` (pinot-core) is a reference implementation that logs each stop.
///
/// [#onRowFailure] is invoked synchronously on the consuming thread, after the failed row is rejected and before the
/// consumer changes its state and reports the stop to the controller. Implementations must be thread-safe (consumers
/// of different partitions call it concurrently), must be fast and must not block, since the consuming thread is held
/// until it returns.
///
/// A listener is never fatal to the table. Its failures are logged and counted in the
/// `ROW_INGESTION_FAILURE_LISTENER_ERRORS` server meter of the table:
/// - a listener that cannot be created or whose [#init] throws is dropped, and the table runs without one;
/// - an [#onRowFailure] that throws does not prevent the consumer from stopping;
/// - a [#close] that throws does not prevent the table from shutting down.
public interface RowIngestionFailureListener {

  /// Initializes the listener for the given table.
  ///
  /// @param tableNameWithType realtime table the listener is created for
  /// @param instanceConfig server instance configs (under `pinot.server.instance`)
  default void init(String tableNameWithType, PinotConfiguration instanceConfig) {
  }

  /// @param failure the row failure, carrying the table, partition, offset, stage and error code of the failed row
  void onRowFailure(RowIngestionException failure);

  /// Releases the resources of the listener when the table data manager shuts down.
  default void close() {
  }
}
