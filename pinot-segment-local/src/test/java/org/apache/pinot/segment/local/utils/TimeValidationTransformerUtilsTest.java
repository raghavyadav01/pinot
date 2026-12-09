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

import org.apache.pinot.common.utils.ThrottledLogger;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.mockito.ArgumentCaptor;
import org.slf4j.Logger;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class TimeValidationTransformerUtilsTest {
  private static final String TIME_COLUMN = "ts";
  // A value that cannot be parsed as epoch millis, and one outside the valid time range (3000-01-01T00:00:00Z)
  private static final String UNPARSEABLE = "alice@example.com";
  private static final long OUT_OF_RANGE = 32_503_680_000_000L;

  @DataProvider
  public Object[][] invalidTimeValues() {
    return new Object[][]{{UNPARSEABLE, UNPARSEABLE}, {OUT_OF_RANGE, "3000-01-01"}};
  }

  /// With redactRowsInLogs, neither the logged message (continueOnError) nor the thrown message carries the value.
  @Test(dataProvider = "invalidTimeValues")
  public void testRedactRowsInLogsLeavesOutTimeValue(Object value, String valueText) {
    Logger logger = mock(Logger.class);
    TimeValidationTransformerUtils.TimeValidationConfig config = config(true, true, logger);
    assertTrue(config.isRedactRowsInLogs());
    assertNull(TimeValidationTransformerUtils.transformTimeValue(config, value));
    ArgumentCaptor<String> message = ArgumentCaptor.forClass(String.class);
    verify(logger).warn(message.capture(), (Throwable) any());
    assertFalse(message.getValue().contains(valueText), message.getValue());

    IllegalStateException e = expectThrows(IllegalStateException.class,
        () -> TimeValidationTransformerUtils.transformTimeValue(config(false, true, logger), value));
    assertFalse(e.getMessage().contains(valueText), e.getMessage());
  }

  /// Without redactRowsInLogs, the value stays in the message as before.
  @Test(dataProvider = "invalidTimeValues")
  public void testTimeValueLoggedWithoutRedaction(Object value, String valueText) {
    Logger logger = mock(Logger.class);
    TimeValidationTransformerUtils.TimeValidationConfig config = config(true, false, logger);
    assertFalse(config.isRedactRowsInLogs());
    assertNull(TimeValidationTransformerUtils.transformTimeValue(config, value));
    ArgumentCaptor<String> message = ArgumentCaptor.forClass(String.class);
    verify(logger).warn(message.capture(), (Throwable) any());
    assertTrue(message.getValue().contains(valueText), message.getValue());
  }

  @Test
  public void testValidTimeValueUnchanged() {
    TimeValidationTransformerUtils.TimeValidationConfig config = config(true, true, mock(Logger.class));
    assertEquals(TimeValidationTransformerUtils.transformTimeValue(config, 1_700_000_000_000L), 1_700_000_000_000L);
  }

  /// Builds the config through [TimeValidationTransformerUtils#getConfig] so the flag is read from the table config,
  /// with the throttled logger swapped for one over the given logger.
  private static TimeValidationTransformerUtils.TimeValidationConfig config(boolean continueOnError,
      boolean redactRowsInLogs, Logger logger) {
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setRowTimeValueCheck(true);
    ingestionConfig.setContinueOnError(continueOnError);
    ingestionConfig.setRedactRowsInLogs(redactRowsInLogs);
    ingestionConfig.setIngestionExceptionLogRateLimitPerMin(100);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("t")
        .setTimeColumnName(TIME_COLUMN).setIngestionConfig(ingestionConfig).build();
    Schema schema = new Schema.SchemaBuilder().setSchemaName("t")
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS").build();
    TimeValidationTransformerUtils.TimeValidationConfig config =
        TimeValidationTransformerUtils.getConfig(tableConfig, schema);
    return new TimeValidationTransformerUtils.TimeValidationConfig(config.getTimeFormatSpec(),
        config.isContinueOnError(), config.isRedactRowsInLogs(), new ThrottledLogger(logger, ingestionConfig));
  }
}
