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
package org.apache.pinot.segment.local.indexsegment.mutable;

import javax.annotation.Nullable;


/// Thrown by [MutableSegmentImpl] when a row cannot be indexed and `failOnRowError` is enabled for the segment.
///
/// It carries the failed column and a stable, value-free error code (for example `FORWARD_INDEX_FAILED`). The
/// realtime consumer turns it into a fully populated `RowIngestionException` with the table, partition and offset of
/// the row. The cause, when present, is the original indexing failure and may contain row content.
public class RowIndexingException extends RuntimeException {
  private final String _column;
  private final String _errorCode;

  public RowIndexingException(String column, String errorCode, @Nullable Throwable cause) {
    super("Failed to index column: " + column + " (" + errorCode + ")", cause);
    _column = column;
    _errorCode = errorCode;
  }

  public String getColumn() {
    return _column;
  }

  public String getErrorCode() {
    return _errorCode;
  }
}
