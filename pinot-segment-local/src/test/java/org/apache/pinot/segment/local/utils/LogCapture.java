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

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;


/// Test helper that captures, while open, every event that reaches the logger config applying to a logger name (each
/// message and the stack trace of its exception). With the test log4j2 configs, `org.apache.pinot` captures the WARN
/// and ERROR events of every Pinot class.
public class LogCapture implements AutoCloseable {
  private final String _loggerName;
  private final StringBuffer _output = new StringBuffer();
  private final AbstractAppender _appender;

  public LogCapture(String loggerName) {
    _loggerName = loggerName;
    _appender = new AbstractAppender("logCapture-" + System.nanoTime(), null, null, true, Property.EMPTY_ARRAY) {
      @Override
      public void append(LogEvent event) {
        _output.append(event.getMessage().getFormattedMessage()).append('\n');
        if (event.getThrown() != null) {
          _output.append(ExceptionUtils.getStackTrace(event.getThrown())).append('\n');
        }
      }
    };
    _appender.start();
    LoggerContext context = (LoggerContext) LogManager.getContext(false);
    context.getConfiguration().getLoggerConfig(loggerName).addAppender(_appender, Level.ALL, null);
    context.updateLoggers();
  }

  public String getOutput() {
    return _output.toString();
  }

  @Override
  public void close() {
    LoggerContext context = (LoggerContext) LogManager.getContext(false);
    context.getConfiguration().getLoggerConfig(_loggerName).removeAppender(_appender.getName());
    context.updateLoggers();
    _appender.stop();
  }
}
