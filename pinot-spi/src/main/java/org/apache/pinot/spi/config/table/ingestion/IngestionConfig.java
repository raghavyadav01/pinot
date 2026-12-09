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
package org.apache.pinot.spi.config.table.ingestion;

import com.fasterxml.jackson.annotation.JsonPropertyDescription;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.pinot.spi.config.BaseJsonConfig;
import org.apache.pinot.spi.utils.CommonConstants;


/// Class representing table ingestion configuration i.e. all configs related to the data source and the ingestion
/// properties and operations
public class IngestionConfig extends BaseJsonConfig {

  @JsonPropertyDescription("Config related to the batch data sources")
  private BatchIngestionConfig _batchIngestionConfig;

  @JsonPropertyDescription("Config related to the stream data sources")
  private StreamIngestionConfig _streamIngestionConfig;

  @JsonPropertyDescription("Configs to fix the data types of the source fields before applying other transforms")
  private List<SourceFieldConfig> _sourceFieldConfigs;

  @JsonPropertyDescription("Config related to filtering records during ingestion")
  private FilterConfig _filterConfig;

  @JsonPropertyDescription("Config related to enriching records during ingestion")
  private List<EnrichmentConfig> _enrichmentConfigs;

  @JsonPropertyDescription("Configs related to record transformation functions applied during ingestion")
  private List<TransformConfig> _transformConfigs;

  @JsonPropertyDescription("Config related to handling complex type")
  private ComplexTypeConfig _complexTypeConfig;

  @JsonPropertyDescription("Config related to the SchemaConformingTransformer")
  private SchemaConformingTransformerConfig _schemaConformingTransformerConfig;

  @JsonPropertyDescription("Configs related to record aggregation function applied during ingestion")
  private List<AggregationConfig> _aggregationConfigs;

  @JsonPropertyDescription("Configs related to skip any row which has error and continue during ingestion")
  private boolean _continueOnError;

  @JsonPropertyDescription("Stop realtime consumption at the first row that fails to decode, transform or index, "
      + "before its offset is consumed, instead of skipping the row. Supersedes the stream config stopOnDecodeError, "
      + "which only covers decoding. Every replica stops at the same offset; to resume, fix the cause (e.g. the "
      + "schema, a transform or the source data), then reset the consuming segment, or disable failOnRowError to "
      + "skip the row. REALTIME only; cannot be combined with continueOnError, dedup or upsert consistencyMode NONE")
  private boolean _failOnRowError;

  @JsonPropertyDescription("Keep row content out of the realtime consumer and re-ingestion logs (decoding, "
      + "transforming, indexing and partition values), segment error info and row failure exceptions, and out of the "
      + "record transformer logs wherever the table's ingestion config is used (realtime consumption, batch and minion "
      + "segment generation). Exceptions are reported by class name, without their messages. Not covered: logs "
      + "written by stream decoder and record enricher plugins themselves, primary keys logged by upsert and dedup "
      + "metadata managers, and the messages of exceptions that fail a batch or minion segment generation job")
  private boolean _redactRowsInLogs;

  @JsonPropertyDescription("Max consecutive failures allowed while fetching record from source.")
  private int _maxConsecutiveRecordFetchFailuresAllowed;

  @JsonPropertyDescription(
      "Configs related to retry segment build on reduced size when previous build fails on Preconditions check")
  private boolean _retryOnSegmentBuildPrecheckFailure;

  @JsonPropertyDescription("Configs related to validate time value for each record during ingestion")
  private boolean _rowTimeValueCheck;

  @JsonPropertyDescription("Configs related to check time value for segment")
  private boolean _segmentTimeValueCheck = true;

  @JsonPropertyDescription("Max exception logs per minute per exception class (0 to disable)")
  private int _ingestionExceptionLogRateLimitPerMin =
      CommonConstants.IngestionConfigs.DEFAULT_INGESTION_EXCEPTION_LOG_RATE_LIMIT_PER_MIN;

  @Nullable
  public BatchIngestionConfig getBatchIngestionConfig() {
    return _batchIngestionConfig;
  }

  @Nullable
  public StreamIngestionConfig getStreamIngestionConfig() {
    return _streamIngestionConfig;
  }

  @Nullable
  public List<SourceFieldConfig> getSourceFieldConfigs() {
    return _sourceFieldConfigs;
  }

  @Nullable
  public FilterConfig getFilterConfig() {
    return _filterConfig;
  }

  @Nullable
  public List<EnrichmentConfig> getEnrichmentConfigs() {
    return _enrichmentConfigs;
  }

  @Nullable
  public List<TransformConfig> getTransformConfigs() {
    return _transformConfigs;
  }

  @Nullable
  public ComplexTypeConfig getComplexTypeConfig() {
    return _complexTypeConfig;
  }

  @Nullable
  public SchemaConformingTransformerConfig getSchemaConformingTransformerConfig() {
    return _schemaConformingTransformerConfig;
  }

  @Nullable
  public List<AggregationConfig> getAggregationConfigs() {
    return _aggregationConfigs;
  }

  public boolean isContinueOnError() {
    return _continueOnError;
  }

  public boolean isFailOnRowError() {
    return _failOnRowError;
  }

  public boolean isRedactRowsInLogs() {
    return _redactRowsInLogs;
  }

  public boolean isRetryOnSegmentBuildPrecheckFailure() {
    return _retryOnSegmentBuildPrecheckFailure;
  }

  public boolean isRowTimeValueCheck() {
    return _rowTimeValueCheck;
  }

  public boolean isSegmentTimeValueCheck() {
    return _segmentTimeValueCheck;
  }

  public int getIngestionExceptionLogRateLimitPerMin() {
    return _ingestionExceptionLogRateLimitPerMin;
  }

  public int getMaxConsecutiveRecordFetchFailuresAllowed() {
    return _maxConsecutiveRecordFetchFailuresAllowed;
  }

  public void setBatchIngestionConfig(BatchIngestionConfig batchIngestionConfig) {
    _batchIngestionConfig = batchIngestionConfig;
  }

  public void setStreamIngestionConfig(StreamIngestionConfig streamIngestionConfig) {
    _streamIngestionConfig = streamIngestionConfig;
  }

  public void setSourceFieldConfigs(List<SourceFieldConfig> sourceFieldConfigs) {
    _sourceFieldConfigs = sourceFieldConfigs;
  }

  public void setFilterConfig(FilterConfig filterConfig) {
    _filterConfig = filterConfig;
  }

  public void setEnrichmentConfigs(List<EnrichmentConfig> enrichmentConfigs) {
    _enrichmentConfigs = enrichmentConfigs;
  }

  public void setTransformConfigs(List<TransformConfig> transformConfigs) {
    _transformConfigs = transformConfigs;
  }

  public void setComplexTypeConfig(ComplexTypeConfig complexTypeConfig) {
    _complexTypeConfig = complexTypeConfig;
  }

  public void setSchemaConformingTransformerConfig(
      SchemaConformingTransformerConfig schemaConformingTransformerConfig) {
    _schemaConformingTransformerConfig = schemaConformingTransformerConfig;
  }

  /// For backward compatibility.
  @SuppressWarnings("unused")
  public void setSchemaConformingTransformerV2Config(
      SchemaConformingTransformerConfig schemaConformingTransformerConfig) {
    _schemaConformingTransformerConfig = schemaConformingTransformerConfig;
  }

  public void setAggregationConfigs(List<AggregationConfig> aggregationConfigs) {
    _aggregationConfigs = aggregationConfigs;
  }

  public void setContinueOnError(boolean continueOnError) {
    _continueOnError = continueOnError;
  }

  public void setFailOnRowError(boolean failOnRowError) {
    _failOnRowError = failOnRowError;
  }

  public void setRedactRowsInLogs(boolean redactRowsInLogs) {
    _redactRowsInLogs = redactRowsInLogs;
  }

  public void setRetryOnSegmentBuildPrecheckFailure(boolean retryOnSegmentBuildPrecheckFailure) {
    _retryOnSegmentBuildPrecheckFailure = retryOnSegmentBuildPrecheckFailure;
  }

  public void setRowTimeValueCheck(boolean rowTimeValueCheck) {
    _rowTimeValueCheck = rowTimeValueCheck;
  }

  public void setSegmentTimeValueCheck(boolean segmentTimeValueCheck) {
    _segmentTimeValueCheck = segmentTimeValueCheck;
  }

  public void setIngestionExceptionLogRateLimitPerMin(int ingestionExceptionLogRateLimitPerMin) {
    _ingestionExceptionLogRateLimitPerMin = ingestionExceptionLogRateLimitPerMin;
  }

  public void setMaxConsecutiveRecordFetchFailuresAllowed(int maxConsecutiveRecordFetchFailuresAllowed) {
    _maxConsecutiveRecordFetchFailuresAllowed = maxConsecutiveRecordFetchFailuresAllowed;
  }
}
