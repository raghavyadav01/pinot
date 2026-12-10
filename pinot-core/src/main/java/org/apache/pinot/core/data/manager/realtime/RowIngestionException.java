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

import javax.annotation.Nullable;


/// Typed failure of a single row during realtime ingestion.
///
/// The exception carries only coordinates (table, partition, offset, column), the ingestion [Stage] and a stable
/// error code. It never carries a row value: the message is built from the coordinates only, so it is safe to log and
/// to persist (for example in segment error info or in the stopped-consuming request sent to the controller). The
/// cause, when present, is the original failure and may contain row content.
///
/// This class is immutable and thread-safe.
public class RowIngestionException extends RuntimeException {
  /// The ingestion stage at which the row failed.
  public enum Stage {
    DECODE, TRANSFORM, INDEX
  }

  private final Stage _stage;
  private final String _errorCode;
  private final String _tableNameWithType;
  private final int _partition;
  private final String _offset;
  @Nullable
  private final String _column;

  public RowIngestionException(Stage stage, String errorCode, String tableNameWithType, int partition, String offset,
      @Nullable String column, @Nullable Throwable cause) {
    super(buildMessage(stage, errorCode, tableNameWithType, partition, offset, column), cause);
    _stage = stage;
    _errorCode = errorCode;
    _tableNameWithType = tableNameWithType;
    _partition = partition;
    _offset = offset;
    _column = column;
  }

  public Stage getStage() {
    return _stage;
  }

  /// Stable, value-free code describing the failure (for example `DECODE_FAILED` or `FORWARD_INDEX_FAILED`).
  public String getErrorCode() {
    return _errorCode;
  }

  public String getTableNameWithType() {
    return _tableNameWithType;
  }

  /// Returns the stream partition (partition group) of the failed row.
  public int getPartition() {
    return _partition;
  }

  /// Returns the stream offset of the failed row.
  public String getOffset() {
    return _offset;
  }

  /// Returns the column that failed, or `null` if the failure is not tied to a single column.
  @Nullable
  public String getColumn() {
    return _column;
  }

  private static String buildMessage(Stage stage, String errorCode, String tableNameWithType, int partition,
      String offset, @Nullable String column) {
    StringBuilder sb = new StringBuilder("Row ingestion failure [stage=").append(stage).append(", code=")
        .append(errorCode).append(", table=").append(tableNameWithType).append(", partition=").append(partition)
        .append(", offset=").append(offset);
    if (column != null) {
      sb.append(", column=").append(column);
    }
    return sb.append(']').toString();
  }
}
