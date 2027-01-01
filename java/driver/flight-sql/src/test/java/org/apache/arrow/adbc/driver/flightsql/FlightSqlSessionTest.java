/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.arrow.adbc.driver.flightsql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.arrow.adbc.core.AdbcConnection;
import org.apache.arrow.adbc.core.AdbcDatabase;
import org.apache.arrow.adbc.core.AdbcDriver;
import org.apache.arrow.adbc.core.AdbcException;
import org.apache.arrow.adbc.core.AdbcStatusCode;
import org.apache.arrow.adbc.core.TypedKey;
import org.apache.arrow.flight.CallHeaders;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.CloseSessionRequest;
import org.apache.arrow.flight.CloseSessionResult;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.FlightServerMiddleware;
import org.apache.arrow.flight.GetSessionOptionsRequest;
import org.apache.arrow.flight.GetSessionOptionsResult;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.SessionOptionValue;
import org.apache.arrow.flight.SessionOptionValueFactory;
import org.apache.arrow.flight.SetSessionOptionsRequest;
import org.apache.arrow.flight.SetSessionOptionsResult;
import org.apache.arrow.flight.sql.NoOpFlightSqlProducer;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.util.AutoCloseables;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests for Flight SQL session management (get/set/erase options, CloseSession). */
class FlightSqlSessionTest {
  private static final String SESSION_HEADER = "x-adbc-session-test";
  private static final FlightServerMiddleware.Key<HeaderCaptureMiddleware> HEADER_CAPTURE_KEY =
      FlightServerMiddleware.Key.of("session-header-capture");

  static BufferAllocator allocator;
  static SessionProducer producer;
  static FlightServer server;
  static AdbcDriver driver;
  static AdbcDatabase database;
  AdbcConnection connection;

  @BeforeAll
  static void beforeAll() throws Exception {
    allocator = new RootAllocator();
    producer = new SessionProducer();
    server =
        FlightServer.builder()
            .allocator(allocator)
            .producer(producer)
            .location(Location.forGrpcInsecure("localhost", 0))
            .middleware(
                HEADER_CAPTURE_KEY,
                (info, incomingHeaders, context) -> new HeaderCaptureMiddleware(incomingHeaders))
            .build();
    server.start();
    driver = new FlightSqlDriver(allocator);
    Map<String, Object> parameters = new HashMap<>();
    AdbcDriver.PARAM_URI.set(
        parameters, Location.forGrpcInsecure("localhost", server.getPort()).getUri().toString());
    parameters.put(
        FlightSqlConnectionProperties.RPC_CALL_HEADER_PREFIX + SESSION_HEADER, "session-token");
    database = driver.open(parameters);
  }

  @BeforeEach
  void beforeEach() throws Exception {
    producer.reset();
    connection = database.connect();
  }

  @AfterEach
  void afterEach() throws Exception {
    AutoCloseables.close(connection);
  }

  @AfterAll
  static void afterAll() throws Exception {
    AutoCloseables.close(database, server, allocator);
  }

  @Test
  void testSetGetStringOption() throws Exception {
    connection.setOption(
        new TypedKey<>(
            FlightSqlConnectionProperties.SESSION_OPTION_PREFIX + "catalog", String.class),
        "my_catalog");

    String value =
        connection.getOption(
            new TypedKey<>(
                FlightSqlConnectionProperties.SESSION_OPTION_PREFIX + "catalog", String.class));
    assertThat(value).isEqualTo("my_catalog");
  }

  @Test
  void testSetGetLongOption() throws Exception {
    connection.setOption(
        new TypedKey<>(FlightSqlConnectionProperties.SESSION_OPTION_PREFIX + "rows", Long.class),
        42L);

    Long value =
        connection.getOption(
            new TypedKey<>(
                FlightSqlConnectionProperties.SESSION_OPTION_PREFIX + "rows", Long.class));
    assertThat(value).isEqualTo(42L);
  }

  @Test
  void testSetGetDoubleOption() throws Exception {
    connection.setOption(
        new TypedKey<>(FlightSqlConnectionProperties.SESSION_OPTION_PREFIX + "ratio", Double.class),
        1.25d);

    Double value =
        connection.getOption(
            new TypedKey<>(
                FlightSqlConnectionProperties.SESSION_OPTION_PREFIX + "ratio", Double.class));
    assertThat(value).isEqualTo(1.25d);
  }

  @ParameterizedTest
  @ValueSource(strings = {"true", "false"})
  void testBooleanOptionRoundTrip(String value) throws Exception {
    String name = FlightSqlConnectionProperties.SESSION_OPTION_BOOL_PREFIX + "flag";
    TypedKey<String> text = new TypedKey<>(name, String.class);
    TypedKey<Boolean> bool = new TypedKey<>(name, Boolean.class);

    connection.setOption(text, value);
    assertThat(connection.getOption(text)).isEqualTo(value);
    assertThat(connection.getOption(bool)).isEqualTo(Boolean.valueOf(value));

    boolean opposite = !Boolean.parseBoolean(value);
    connection.setOption(bool, opposite);
    assertThat(connection.getOption(bool)).isEqualTo(opposite);
    assertThat(connection.getOption(text)).isEqualTo(Boolean.toString(opposite));
  }

  @Test
  void testBooleanStringGetterRequiresFlightBoolean() throws Exception {
    connection.setOption(
        new TypedKey<>(FlightSqlConnectionProperties.SESSION_OPTION_PREFIX + "flag", String.class),
        "true");
    TypedKey<String> key =
        new TypedKey<>(
            FlightSqlConnectionProperties.SESSION_OPTION_BOOL_PREFIX + "flag", String.class);

    AdbcException ex = assertThrows(AdbcException.class, () -> connection.getOption(key));
    assertThat(ex.getStatus()).isEqualTo(AdbcStatusCode.NOT_FOUND);
    assertThat(ex.getMessage()).contains("String", "Boolean");
  }

  @Test
  void testSetGetStringListOptionAsArray() throws Exception {
    connection.setOption(
        new TypedKey<>(
            FlightSqlConnectionProperties.SESSION_OPTION_STRING_LIST_PREFIX + "tags",
            String[].class),
        new String[] {"a", "b", "c"});

    String[] value =
        connection.getOption(
            new TypedKey<>(
                FlightSqlConnectionProperties.SESSION_OPTION_STRING_LIST_PREFIX + "tags",
                String[].class));
    assertThat(value).containsExactly("a", "b", "c");
  }

  @Test
  void testSetGetStringListOptionAsJson() throws Exception {
    connection.setOption(
        new TypedKey<>(
            FlightSqlConnectionProperties.SESSION_OPTION_STRING_LIST_PREFIX + "tags", String.class),
        "[\"x\",\"y\"]");

    String[] value =
        connection.getOption(
            new TypedKey<>(
                FlightSqlConnectionProperties.SESSION_OPTION_STRING_LIST_PREFIX + "tags",
                String[].class));
    assertThat(value).containsExactly("x", "y");
  }

  @Test
  void testGetStringListOptionAsJson() throws Exception {
    connection.setOption(
        new TypedKey<>(
            FlightSqlConnectionProperties.SESSION_OPTION_STRING_LIST_PREFIX + "tags",
            String[].class),
        new String[] {"x", "y"});

    String value =
        connection.getOption(
            new TypedKey<>(
                FlightSqlConnectionProperties.SESSION_OPTION_STRING_LIST_PREFIX + "tags",
                String.class));
    assertThat(value).isEqualTo("[\"x\",\"y\"]");
  }

  @Test
  void testNumericTypeMismatchDoesNotNarrow() throws Exception {
    producer.sessionOptions.put("number", SessionOptionValueFactory.makeSessionOptionValue(12.9d));

    AdbcException ex =
        assertThrows(
            AdbcException.class,
            () ->
                connection.getOption(
                    new TypedKey<>(
                        FlightSqlConnectionProperties.SESSION_OPTION_PREFIX + "number",
                        Long.class)));
    assertThat(ex.getStatus()).isEqualTo(AdbcStatusCode.NOT_FOUND);
    assertThat(ex.getMessage()).contains("Double").contains("Long");
  }

  @Test
  void testStringDoesNotCoerceToStringList() throws Exception {
    producer.sessionOptions.put(
        "tags", SessionOptionValueFactory.makeSessionOptionValue("not-a-list"));

    AdbcException ex =
        assertThrows(
            AdbcException.class,
            () ->
                connection.getOption(
                    new TypedKey<>(
                        FlightSqlConnectionProperties.SESSION_OPTION_STRING_LIST_PREFIX + "tags",
                        String[].class)));
    assertThat(ex.getStatus()).isEqualTo(AdbcStatusCode.NOT_FOUND);
  }

  @Test
  void testNonFiniteDoublePreservedForTypedGet() throws Exception {
    producer.sessionOptions.put(
        "nan", SessionOptionValueFactory.makeSessionOptionValue(Double.NaN));

    Double value =
        connection.getOption(
            new TypedKey<>(
                FlightSqlConnectionProperties.SESSION_OPTION_PREFIX + "nan", Double.class));
    assertThat(value).isNaN();
  }

  @Test
  void testNonFiniteDoublesSerializedAsStringsInBlob() throws Exception {
    producer.sessionOptions.put(
        "nan", SessionOptionValueFactory.makeSessionOptionValue(Double.NaN));
    producer.sessionOptions.put(
        "positiveInfinity",
        SessionOptionValueFactory.makeSessionOptionValue(Double.POSITIVE_INFINITY));
    producer.sessionOptions.put(
        "negativeInfinity",
        SessionOptionValueFactory.makeSessionOptionValue(Double.NEGATIVE_INFINITY));

    String blob =
        connection.getOption(
            new TypedKey<>(FlightSqlConnectionProperties.SESSION_OPTIONS, String.class));
    assertThat(blob).contains("\"nan\":\"NaN\"");
    assertThat(blob).contains("\"positiveInfinity\":\"Infinity\"");
    assertThat(blob).contains("\"negativeInfinity\":\"-Infinity\"");
  }

  @Test
  void testMalformedStringListJsonRejected() {
    AdbcException ex =
        assertThrows(
            AdbcException.class,
            () ->
                connection.setOption(
                    new TypedKey<>(
                        FlightSqlConnectionProperties.SESSION_OPTION_STRING_LIST_PREFIX + "tags",
                        String.class),
                    "[\"a\","));
    assertThat(ex.getStatus()).isEqualTo(AdbcStatusCode.INVALID_ARGUMENT);
    assertThat(ex.getCause()).isNotNull();
  }

  @ParameterizedTest
  @ValueSource(strings = {"TRUE", "False", " true", "false ", "1", "0", "yes", ""})
  void testInvalidBooleanRejectedBeforeRpc(String value) {
    TypedKey<String> key =
        new TypedKey<>(
            FlightSqlConnectionProperties.SESSION_OPTION_BOOL_PREFIX + "flag", String.class);

    AdbcException ex = assertThrows(AdbcException.class, () -> connection.setOption(key, value));
    assertThat(ex.getStatus()).isEqualTo(AdbcStatusCode.NOT_IMPLEMENTED);
    assertThat(producer.setCalls.get()).isZero();
  }

  @Test
  void testEmptyOptionNameRejectedBeforeRpc() {
    AdbcException ex =
        assertThrows(
            AdbcException.class,
            () ->
                connection.setOption(
                    new TypedKey<>(
                        FlightSqlConnectionProperties.SESSION_OPTION_PREFIX, String.class),
                    "value"));
    assertThat(ex.getStatus()).isEqualTo(AdbcStatusCode.INVALID_ARGUMENT);
    assertThat(producer.sessionOptions).isEmpty();
  }

  @Test
  void testNullOptionValueRejected() {
    TypedKey<String> key =
        new TypedKey<>(
            FlightSqlConnectionProperties.SESSION_OPTION_PREFIX + "nullable", String.class);
    AdbcException ex = assertThrows(AdbcException.class, () -> connection.setOption(key, null));
    assertThat(ex.getStatus()).isEqualTo(AdbcStatusCode.INVALID_ARGUMENT);
  }

  @Test
  void testEraseOption() throws Exception {
    connection.setOption(
        new TypedKey<>(
            FlightSqlConnectionProperties.SESSION_OPTION_PREFIX + "toErase", String.class),
        "value");

    connection.setOption(
        new TypedKey<>(
            FlightSqlConnectionProperties.SESSION_OPTION_ERASE_PREFIX + "toErase", String.class),
        "");

    AdbcException ex =
        assertThrows(
            AdbcException.class,
            () ->
                connection.getOption(
                    new TypedKey<>(
                        FlightSqlConnectionProperties.SESSION_OPTION_PREFIX + "toErase",
                        String.class)));
    assertThat(ex.getStatus()).isEqualTo(AdbcStatusCode.NOT_FOUND);
  }

  @Test
  void testGetSessionOptionsBlob() throws Exception {
    connection.setOption(
        new TypedKey<>(FlightSqlConnectionProperties.SESSION_OPTION_PREFIX + "k1", String.class),
        "v1");

    String blob =
        connection.getOption(
            new TypedKey<>(FlightSqlConnectionProperties.SESSION_OPTIONS, String.class));
    assertThat(blob).contains("\"k1\"");
    assertThat(blob).contains("\"v1\"");
  }

  @Test
  void testExplicitSessionCloseKeepsConnectionUsable() throws Exception {
    TypedKey<String> key =
        new TypedKey<>(
            FlightSqlConnectionProperties.SESSION_OPTION_PREFIX + "catalog", String.class);
    connection.setOption(key, "first");
    FlightSqlClientWithCallOptions client = ((FlightSqlConnection) connection).getClient();
    client.closeSession(new CloseSessionRequest());
    assertThat(producer.closeSessionHeaderValueCount.get()).isEqualTo(1);
    AdbcException ex = assertThrows(AdbcException.class, () -> connection.getOption(key));
    assertThat(ex.getStatus()).isEqualTo(AdbcStatusCode.NOT_FOUND);

    connection.setOption(key, "second");
    assertThat(connection.getOption(key)).isEqualTo("second");
  }

  @Test
  void testServerRejectsBooleanValue() {
    producer.rejectSet.set(true);
    TypedKey<String> key =
        new TypedKey<>(
            FlightSqlConnectionProperties.SESSION_OPTION_BOOL_PREFIX + "flag", String.class);

    AdbcException ex = assertThrows(AdbcException.class, () -> connection.setOption(key, "true"));
    assertThat(ex.getStatus()).isEqualTo(AdbcStatusCode.INVALID_ARGUMENT);
    assertThat(ex.getMessage()).contains("flag", "INVALID_VALUE");
    assertThat(producer.setCalls.get()).isEqualTo(1);
  }

  @Test
  void testCloseSessionCalledOnClose() throws Exception {
    producer.closeSessionCalled.set(false);
    connection.close();
    connection = null; // prevent double-close in afterEach
    assertThat(producer.closeSessionCalled.get()).isTrue();
  }

  @Test
  void testCloseSessionReceivesConnectionHeaderExactlyOnce() throws Exception {
    connection.close();
    connection = null;
    assertThat(producer.closeSessionHeaderValueCount.get()).isEqualTo(1);
  }

  @Test
  void testCloseDoesNotThrowWhenServerReturnsUnimplemented() throws Exception {
    producer.rejectClose.set(true);
    connection.close(); // must not throw
    connection = null;
  }

  @Test
  void testGetSessionOptionsBlobEmptyWhenServerReturnsUnimplemented() throws Exception {
    producer.rejectGetSession.set(true);
    String blob =
        connection.getOption(
            new TypedKey<>(FlightSqlConnectionProperties.SESSION_OPTIONS, String.class));
    assertThat(blob).isEqualTo("{}");
  }

  @Test
  void testGetSessionOptionsBlobEmptyWhenServerReturnsInvalidArgument() throws Exception {
    producer.rejectGetSessionInvalidArgument.set(true);
    String blob =
        connection.getOption(
            new TypedKey<>(FlightSqlConnectionProperties.SESSION_OPTIONS, String.class));
    assertThat(blob).isEqualTo("{}");
  }

  @Test
  void testSetOptionReadOnlyBlobThrows() {
    AdbcException ex =
        assertThrows(
            AdbcException.class,
            () ->
                connection.setOption(
                    new TypedKey<>(FlightSqlConnectionProperties.SESSION_OPTIONS, String.class),
                    "{}"));
    assertThat(ex.getStatus()).isEqualTo(AdbcStatusCode.NOT_IMPLEMENTED);
  }

  static class HeaderCaptureMiddleware implements FlightServerMiddleware {
    final int headerValueCount;

    HeaderCaptureMiddleware(CallHeaders incomingHeaders) {
      int count = 0;
      for (String ignored : incomingHeaders.getAll(SESSION_HEADER)) {
        count++;
      }
      headerValueCount = count;
    }

    @Override
    public void onBeforeSendingHeaders(CallHeaders outgoingHeaders) {}

    @Override
    public void onCallCompleted(CallStatus status) {}

    @Override
    public void onCallErrored(Throwable err) {}
  }

  // ----- Server-side producer -----

  static class SessionProducer extends NoOpFlightSqlProducer {
    private final Map<String, SessionOptionValue> sessionOptions = new ConcurrentHashMap<>();
    final AtomicInteger setCalls = new AtomicInteger();
    final AtomicInteger getCalls = new AtomicInteger();
    final AtomicBoolean closeSessionCalled = new AtomicBoolean(false);
    final AtomicBoolean rejectSet = new AtomicBoolean(false);
    final AtomicBoolean rejectClose = new AtomicBoolean(false);
    final AtomicBoolean rejectGetSession = new AtomicBoolean(false);
    final AtomicBoolean rejectGetSessionInvalidArgument = new AtomicBoolean(false);
    final AtomicInteger closeSessionHeaderValueCount = new AtomicInteger(-1);

    void reset() {
      sessionOptions.clear();
      setCalls.set(0);
      getCalls.set(0);
      closeSessionCalled.set(false);
      rejectSet.set(false);
      rejectClose.set(false);
      rejectGetSession.set(false);
      rejectGetSessionInvalidArgument.set(false);
      closeSessionHeaderValueCount.set(-1);
    }

    @Override
    public void setSessionOptions(
        SetSessionOptionsRequest request,
        CallContext context,
        StreamListener<SetSessionOptionsResult> listener) {
      setCalls.incrementAndGet();
      if (rejectSet.get()) {
        listener.onNext(
            new SetSessionOptionsResult(
                Collections.singletonMap(
                    "flag",
                    new SetSessionOptionsResult.Error(
                        SetSessionOptionsResult.ErrorValue.INVALID_VALUE))));
        listener.onCompleted();
        return;
      }
      for (Map.Entry<String, SessionOptionValue> e : request.getSessionOptions().entrySet()) {
        if (e.getValue().isEmpty()) {
          sessionOptions.remove(e.getKey());
        } else {
          sessionOptions.put(e.getKey(), e.getValue());
        }
      }
      listener.onNext(new SetSessionOptionsResult(Collections.emptyMap()));
      listener.onCompleted();
    }

    @Override
    public void getSessionOptions(
        GetSessionOptionsRequest request,
        CallContext context,
        StreamListener<GetSessionOptionsResult> listener) {
      getCalls.incrementAndGet();
      if (rejectGetSessionInvalidArgument.get()) {
        listener.onError(CallStatus.INVALID_ARGUMENT.toRuntimeException());
        return;
      }
      if (rejectGetSession.get()) {
        listener.onError(CallStatus.UNIMPLEMENTED.toRuntimeException());
        return;
      }
      listener.onNext(new GetSessionOptionsResult(new HashMap<>(sessionOptions)));
      listener.onCompleted();
    }

    @Override
    public void closeSession(
        CloseSessionRequest request,
        CallContext context,
        StreamListener<CloseSessionResult> listener) {
      HeaderCaptureMiddleware middleware = context.getMiddleware(HEADER_CAPTURE_KEY);
      closeSessionHeaderValueCount.set(middleware == null ? -1 : middleware.headerValueCount);
      if (rejectClose.get()) {
        listener.onError(CallStatus.UNIMPLEMENTED.toRuntimeException());
        return;
      }
      sessionOptions.clear();
      closeSessionCalled.set(true);
      listener.onNext(new CloseSessionResult(CloseSessionResult.Status.CLOSED));
      listener.onCompleted();
    }
  }
}
