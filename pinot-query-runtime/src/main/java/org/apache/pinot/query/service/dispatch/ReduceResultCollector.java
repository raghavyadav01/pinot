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
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;
import org.apache.pinot.common.response.broker.QueryProcessingException;
import org.apache.pinot.spi.exception.QueryErrorCode;


/// Collects the rows of the multi-stage broker reduce stage and enforces the optional `maxRowsInResult` and
/// `maxBytesInResult` query options while the rows are appended, so that the bound holds during the reduce and not
/// after the whole result has been materialized.
///
/// Sizes are estimates of the retained heap: a per-value object overhead plus the payload width of the stored value
/// (fixed widths for numbers, two bytes per character for strings, the length for byte arrays, and the sum of the
/// elements for arrays), plus a per-row overhead for the row array. When no limit is set the collector only appends
/// rows and skips the size estimation.
///
/// Once a limit is exceeded the offending row is not stored, [#isLimitExceeded()] returns `true`, and the caller is
/// expected to stop reducing and to surface [#getLimitException()].
///
/// Not thread-safe: one instance is used by the single thread that runs the reduce stage.
@NotThreadSafe
final class ReduceResultCollector {
  /// Estimated heap overhead of one boxed value or array header.
  static final int VALUE_OVERHEAD_BYTES = 16;
  /// Estimated heap size of one reference slot in a row array.
  static final int REFERENCE_BYTES = 8;

  private final int _numColumns;
  private final int _maxRows;
  private final long _maxBytes;
  private final boolean _measureBytes;
  private final ArrayList<Object[]> _rows = new ArrayList<>();
  private long _numBytes;
  private QueryProcessingException _limitException;
  private QueryErrorCode _limitErrorCode;

  /// @param numColumns number of columns of every row
  /// @param maxRows maximum number of rows, or `null` when unbounded
  /// @param maxBytes maximum estimated bytes, or `null` when unbounded
  ReduceResultCollector(int numColumns, @Nullable Integer maxRows, @Nullable Long maxBytes) {
    _numColumns = numColumns;
    _maxRows = maxRows != null ? maxRows : Integer.MAX_VALUE;
    _maxBytes = maxBytes != null ? maxBytes : Long.MAX_VALUE;
    _measureBytes = maxBytes != null;
  }

  /// Reserves room for `numRows` more rows without exceeding the row limit.
  void ensureCapacity(int numRows) {
    long target = Math.min((long) _rows.size() + numRows, _maxRows);
    if (target > _rows.size()) {
      _rows.ensureCapacity((int) target);
    }
  }

  /// Returns whether another row can still be added. Records the limit error when the row limit has been reached.
  boolean canAddRow() {
    if (_limitException != null) {
      return false;
    }
    if (_rows.size() >= _maxRows) {
      fail(QueryErrorCode.RESULT_ROW_LIMIT_EXCEEDED,
          "Result exceeds the maximum of " + _maxRows + " rows (option maxRowsInResult). Add filters or a LIMIT");
      return false;
    }
    return true;
  }

  /// Adds a row unless it would exceed the byte limit. Returns whether the row was added.
  boolean addRow(Object[] row) {
    if (_measureBytes) {
      long rowBytes = estimateRowBytes(row);
      if (_numBytes + rowBytes > _maxBytes) {
        fail(QueryErrorCode.RESULT_SIZE_LIMIT_EXCEEDED,
            "Result exceeds the maximum size of " + _maxBytes + " bytes (option maxBytesInResult). "
                + "Add filters or a LIMIT");
        return false;
      }
      _numBytes += rowBytes;
    }
    _rows.add(row);
    return true;
  }

  boolean isLimitExceeded() {
    return _limitException != null;
  }

  @Nullable
  QueryProcessingException getLimitException() {
    return _limitException;
  }

  @Nullable
  QueryErrorCode getLimitErrorCode() {
    return _limitErrorCode;
  }

  ArrayList<Object[]> getRows() {
    return _rows;
  }

  private void fail(QueryErrorCode errorCode, String message) {
    _limitErrorCode = errorCode;
    _limitException = new QueryProcessingException(errorCode, message);
  }

  private long estimateRowBytes(Object[] row) {
    long bytes = VALUE_OVERHEAD_BYTES + (long) REFERENCE_BYTES * _numColumns;
    for (Object value : row) {
      if (value != null) {
        bytes += estimateValueBytes(value);
      }
    }
    return bytes;
  }

  /// Estimates the retained heap size of a single non-null result value.
  static long estimateValueBytes(Object value) {
    if (value instanceof String) {
      return VALUE_OVERHEAD_BYTES + 2L * ((String) value).length();
    }
    if (value instanceof Integer || value instanceof Float || value instanceof Boolean) {
      return VALUE_OVERHEAD_BYTES + 4;
    }
    if (value instanceof Long || value instanceof Double || value instanceof Timestamp) {
      return VALUE_OVERHEAD_BYTES + 8;
    }
    if (value instanceof BigDecimal) {
      return VALUE_OVERHEAD_BYTES + 32 + ((BigDecimal) value).precision();
    }
    if (value instanceof byte[]) {
      return VALUE_OVERHEAD_BYTES + ((byte[]) value).length;
    }
    if (value instanceof int[]) {
      return VALUE_OVERHEAD_BYTES + 4L * ((int[]) value).length;
    }
    if (value instanceof float[]) {
      return VALUE_OVERHEAD_BYTES + 4L * ((float[]) value).length;
    }
    if (value instanceof long[]) {
      return VALUE_OVERHEAD_BYTES + 8L * ((long[]) value).length;
    }
    if (value instanceof double[]) {
      return VALUE_OVERHEAD_BYTES + 8L * ((double[]) value).length;
    }
    if (value instanceof boolean[]) {
      return VALUE_OVERHEAD_BYTES + ((boolean[]) value).length;
    }
    if (value instanceof Object[]) {
      Object[] array = (Object[]) value;
      long bytes = VALUE_OVERHEAD_BYTES + (long) REFERENCE_BYTES * array.length;
      for (Object element : array) {
        if (element != null) {
          bytes += estimateValueBytes(element);
        }
      }
      return bytes;
    }
    if (value instanceof List) {
      long bytes = VALUE_OVERHEAD_BYTES;
      for (Object element : (List<?>) value) {
        bytes += REFERENCE_BYTES + (element != null ? estimateValueBytes(element) : 0);
      }
      return bytes;
    }
    // Unknown value types (for example maps): a conservative constant
    return VALUE_OVERHEAD_BYTES + 64;
  }
}
