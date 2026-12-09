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
package org.apache.pinot.core.query.serving;

import java.util.List;
import javax.annotation.Nullable;
import org.apache.pinot.core.data.manager.InstanceDataManager;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.spi.env.PinotConfiguration;


/// Server-side gate that decides whether a scan may serve the segments it acquired, and whether it may still emit
/// data while it runs.
///
/// Lifecycle of one scan (one physical table of one request on one server), all driven by the query executor:
/// 1. [#checkAdmission] after the segments are acquired, with the requested and the acquired segments. It returns a
///    token, or throws [ServingDeniedException] to fail the scan.
/// 2. [#checkEmit] before every streamed block, and once more on the final response before the executor returns it.
/// 3. [#ack] once, either for a final response without error (`cutShort` false), or for a streamed scan whose consumer
///    stopped it early, e.g. a multi-stage leaf stage whose LIMIT is reached or whose join side is empty (`cutShort`
///    true). A cut short scan may be interrupted at any point: only the blocks that passed [#checkEmit] before that
///    were emitted, there is no final response, and [#checkEmit] is not called again.
/// 4. [#release] exactly once, before the executor returns (also on failure).
///
/// Acks are returned to the broker in the `servingAck` response metadata (`DataTable.MetadataKey.SERVING_ACK`) of the
/// server response, and reported as `servingAcks` in the broker response of both query engines. An ack must not
/// contain `'\n'` (the acks of the scans of one response are joined with it) and must be shorter than 64 KB in
/// modified UTF-8 (the multi-stage engine writes each ack with `DataOutput.writeUTF`). Identical acks are
/// reported once: a gate whose broker counts scans must make each ack unique, e.g. with a per-scan nonce.
///
/// The acquired segments are released before the final [#checkEmit], [#ack] and [#release], so the gate must not
/// use the acquired [IndexSegment]s after [#checkAdmission] returns; it keeps what it needs in its token. A gate that
/// throws anything else than [ServingDeniedException] fails the scan closed as well.
///
/// A denial surfaces as a `SERVING_DENIED` query error. The message of a [ServingDeniedException] is returned to the
/// client as is, so it must not carry anything the client may not see. Any other exception from [#checkEmit] or
/// [#ack] is logged on the server and returned to the client as a fixed message, without its detail. Any other
/// exception from [#checkAdmission] fails the scan like any query execution error, whose message (as for every
/// execution error) includes the exception message, so a gate should not throw internals from it.
///
/// A denial at admission or on the final response drops all data of the response. When the results are streamed
/// (gRPC streaming or the multi-stage leaf stage), blocks sent before a denial are not recalled: the response then
/// ends with the SERVING_DENIED error, and the client must discard the rows it already received.
///
/// The default gate ([#ALLOW_ALL]) admits everything and is skipped entirely by the server. A custom gate is
/// configured with the query executor config `serving.gate.class` (full key
/// `pinot.server.query.executor.serving.gate.class`) and must have a public no-arg constructor. Implementations must
/// be thread-safe and fast: they run on query threads, and [#ack] and [#release] may run on an interrupted thread, so
/// they must not block.
public interface SegmentServingGate {
  SegmentServingGate ALLOW_ALL = new SegmentServingGate() {
  };

  /// Initializes the gate once, before the server serves queries.
  ///
  /// @param config the query executor configs under `serving.gate` (full prefix
  ///               `pinot.server.query.executor.serving.gate`)
  /// @param instanceDataManager data manager of the server, e.g. to look up the config of a table
  default void init(PinotConfiguration config, InstanceDataManager instanceDataManager) {
  }

  /// Stops the gate when the query executor shuts down.
  default void shutDown() {
  }

  /// Admits a scan.
  ///
  /// @param tableNameWithType physical table being scanned
  /// @param requestedSegments segments requested by the broker (mandatory and optional ones)
  /// @param acquiredSegments segments actually acquired on this server, including any added by the server. A segment
  ///                         that exposes several index segments (e.g. during a commit) contributes all of them.
  /// @param requestId request id
  /// @param requestArrivalTimeMs arrival time of the request on this server, in [System#currentTimeMillis] units
  /// @return the token passed to the other methods for this scan
  default ServingToken checkAdmission(String tableNameWithType, List<String> requestedSegments,
      List<IndexSegment> acquiredSegments, long requestId, long requestArrivalTimeMs)
      throws ServingDeniedException {
    return ServingToken.NONE;
  }

  /// Called before every emission of data from the scan.
  default void checkEmit(ServingToken token)
      throws ServingDeniedException {
  }

  /// Returns the acknowledgement of the scan, or `null` for none.
  ///
  /// @param cutShort whether the consumer stopped the scan early: only the blocks checked by [#checkEmit] so far were
  ///                 emitted, and the scan has no final response
  @Nullable
  default String ack(ServingToken token, boolean cutShort) {
    return null;
  }

  /// Releases the scan. Called exactly once per admitted scan.
  default void release(ServingToken token) {
  }
}
