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
package org.apache.pinot.broker.broker;

/// A network endpoint that is hosted by the broker next to the REST and gRPC servers, for example the Postgres wire
/// protocol listener.
///
/// Implementations are created by the broker starter through reflection, with the constructor documented by the
/// starter, only when the endpoint is configured. The broker calls [#start()] once after the request handler is ready
/// and [#shutdown()] once while the broker stops, before the request handler is shut down. Implementations must be
/// safe to call from the broker starter thread; [#shutdown()] must not throw.
public interface BrokerAuxiliaryServer {

  /// Binds the endpoint and starts serving. Throws if the endpoint cannot start, which fails the broker startup.
  void start()
      throws Exception;

  /// Stops serving and releases all resources. Running work is given a bounded time to drain.
  void shutdown();
}
