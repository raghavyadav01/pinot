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
package org.apache.pinot.segment.local.utils;

/// Stand-in for an exception whose message may contain row content, used when the ingestion config sets
/// `redactRowsInLogs`: it keeps the class name and the stack trace of the original exception, but not its message nor
/// its causes.
public final class RedactedException extends Exception {
  public RedactedException(Throwable original) {
    super(original.getClass().getName() + " (details redacted)");
    setStackTrace(original.getStackTrace());
  }

  /// Returns the exception to log or attach as cause: `e` itself, or a [RedactedException] for it when `redact` is
  /// set.
  public static Exception redactIfNeeded(Exception e, boolean redact) {
    return redact ? new RedactedException(e) : e;
  }
}
