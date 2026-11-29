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
package org.apache.pinot.broker.requesthandler;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.pinot.common.response.BrokerResponse;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.trace.DefaultRequestContext;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;


public class BrokerRequestHandlerDelegateTest {

  @Test
  public void testSkipResultFormatIsRejectedWithGetCursor()
      throws Exception {
    BaseSingleStageBrokerRequestHandler singleStage = mock(BaseSingleStageBrokerRequestHandler.class);
    MultiStageBrokerRequestHandler multiStage = mock(MultiStageBrokerRequestHandler.class);
    BrokerRequestHandlerDelegate delegate = new BrokerRequestHandlerDelegate(singleStage, multiStage, null, null);
    ObjectNode request = JsonUtils.newObjectNode();
    String sql = "SET useMultistageEngine=true; SET skipResultFormat=true; SET getCursor=true; SELECT 1";
    request.put(Request.SQL, sql);

    BrokerResponse response = delegate.handleRequest(request, CalciteSqlParser.compileToSqlNodeAndOptions(sql), null,
        new DefaultRequestContext(), null);

    assertEquals(response.getExceptions().size(), 1);
    assertEquals(response.getExceptions().get(0).getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
    assertTrue(response.getExceptions().get(0).getMessage().contains("skipResultFormat"));
    verifyNoInteractions(multiStage);
  }

  @Test
  public void testSkipResultFormatIsForwardedToTheMultiStageHandler()
      throws Exception {
    BaseSingleStageBrokerRequestHandler singleStage = mock(BaseSingleStageBrokerRequestHandler.class);
    MultiStageBrokerRequestHandler multiStage = mock(MultiStageBrokerRequestHandler.class);
    BrokerResponse expected = mock(BrokerResponse.class);
    when(multiStage.handleRequest(any(), any(), any(), any(), any())).thenReturn(expected);
    BrokerRequestHandlerDelegate delegate = new BrokerRequestHandlerDelegate(singleStage, multiStage, null, null);
    ObjectNode request = JsonUtils.newObjectNode();
    String sql = "SET useMultistageEngine=true; SET skipResultFormat=true; SELECT 1";
    request.put(Request.SQL, sql);

    BrokerResponse response = delegate.handleRequest(request, CalciteSqlParser.compileToSqlNodeAndOptions(sql), null,
        new DefaultRequestContext(), null);

    assertEquals(response, expected);
    verify(multiStage).handleRequest(any(), any(), any(), any(), any());
  }
}
