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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.arrow.adbc.core.AdbcException;
import org.apache.arrow.adbc.core.AdbcStatusCode;
import org.apache.arrow.adbc.core.TypedKey;
import org.apache.arrow.flight.NoOpSessionOptionValueVisitor;
import org.apache.arrow.flight.SessionOptionValue;
import org.apache.arrow.flight.SessionOptionValueFactory;
import org.checkerframework.checker.nullness.qual.Nullable;

/** Package-private helpers for Flight SQL session option serialization and type conversion. */
final class FlightSqlSessionUtil {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final ObjectReader STRICT_JSON_READER =
      MAPPER.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

  /**
   * Extracts the native Java value from a {@link SessionOptionValue}. String arrays are defensively
   * cloned. Void returns {@code null}.
   */
  private static final NoOpSessionOptionValueVisitor<Object> TO_JAVA =
      new NoOpSessionOptionValueVisitor<Object>() {
        @Override
        public Object visit(String v) {
          return v;
        }

        @Override
        public Object visit(boolean v) {
          return v;
        }

        @Override
        public Object visit(long v) {
          return v;
        }

        @Override
        public Object visit(double v) {
          return v;
        }

        @Override
        public Object visit(String[] v) {
          return v.clone();
        }
      };

  /** Serializes all session options to a JSON object string. */
  static String toJson(Map<String, SessionOptionValue> opts) throws AdbcException {
    Map<String, @Nullable Object> map = new LinkedHashMap<>();
    for (Map.Entry<String, SessionOptionValue> e : opts.entrySet()) {
      // Jackson writes non-finite doubles as JSON strings, preserving the typed value on reads.
      map.put(e.getKey(), e.getValue().acceptVisitor(TO_JAVA));
    }
    try {
      return MAPPER.writeValueAsString(map);
    } catch (JsonProcessingException e) {
      throw AdbcException.internal("[Flight SQL] Failed to serialize session options").withCause(e);
    }
  }

  /** Parses a strict JSON string array (used when a string-list option is supplied as JSON). */
  private static String[] parseJsonArray(String json) throws AdbcException {
    try {
      final JsonNode root = STRICT_JSON_READER.readTree(json);
      if (root == null || !root.isArray()) {
        throw AdbcException.invalidArgument(
            "[Flight SQL] Expected JSON array for string list option, got: " + json);
      }

      final String[] result = new String[root.size()];
      for (int i = 0; i < root.size(); i++) {
        final JsonNode element = root.get(i);
        if (!element.isTextual()) {
          throw AdbcException.invalidArgument(
              "[Flight SQL] Expected string at index "
                  + i
                  + " in string list option, got: "
                  + element);
        }
        result[i] = element.textValue();
      }
      return result;
    } catch (JsonProcessingException e) {
      throw AdbcException.invalidArgument(
              "[Flight SQL] Expected JSON array for string list option, got: " + json)
          .withCause(e);
    }
  }

  /** Validates and defensively copies a direct string-list option value. */
  private static String[] validateStringArray(String[] values) throws AdbcException {
    final String[] result = values.clone();
    for (int i = 0; i < result.length; i++) {
      if (result[i] == null) {
        throw AdbcException.invalidArgument(
            "[Flight SQL] String list option contains null at index " + i);
      }
    }
    return result;
  }

  /** Recognize the prefixes shared by getters and setters. */
  static @Nullable String optionPrefix(String key) {
    if (key.startsWith(FlightSqlConnectionProperties.SESSION_OPTION_BOOL_PREFIX)) {
      return FlightSqlConnectionProperties.SESSION_OPTION_BOOL_PREFIX;
    }
    if (key.startsWith(FlightSqlConnectionProperties.SESSION_OPTION_STRING_LIST_PREFIX)) {
      return FlightSqlConnectionProperties.SESSION_OPTION_STRING_LIST_PREFIX;
    }
    if (key.startsWith(FlightSqlConnectionProperties.SESSION_OPTION_PREFIX)) {
      return FlightSqlConnectionProperties.SESSION_OPTION_PREFIX;
    }
    return null;
  }

  static String optionName(String key, String prefix) throws AdbcException {
    final String name = key.substring(prefix.length());
    if (name.isEmpty()) {
      throw AdbcException.invalidArgument("[Flight SQL] Session option name must not be empty");
    }
    return name;
  }

  /** Returns the required Flight value type, or null for an unsupported key. */
  static @Nullable Class<?> expectedType(TypedKey<?> key, String prefix) {
    final Class<?> type = key.getType();
    if (prefix.equals(FlightSqlConnectionProperties.SESSION_OPTION_BOOL_PREFIX)) {
      return type == Boolean.class || type == String.class ? Boolean.class : null;
    }
    if (prefix.equals(FlightSqlConnectionProperties.SESSION_OPTION_STRING_LIST_PREFIX)) {
      return type == String[].class || type == String.class ? String[].class : null;
    }
    if (prefix.equals(FlightSqlConnectionProperties.SESSION_OPTION_PREFIX)) {
      return type == String.class || type == Long.class || type == Double.class ? type : null;
    }
    return null;
  }

  /** Encode a value after validating the key and its Java type. */
  static SessionOptionValue toFlightValue(String name, Class<?> expectedType, Object value)
      throws AdbcException {
    if (expectedType == Boolean.class) {
      return SessionOptionValueFactory.makeSessionOptionValue(
          value instanceof String ? parseStrictBoolean((String) value, name) : (Boolean) value);
    }
    if (expectedType == String[].class) {
      return SessionOptionValueFactory.makeSessionOptionValue(
          value instanceof String
              ? parseJsonArray((String) value)
              : validateStringArray((String[]) value));
    }
    if (expectedType == Long.class) {
      return SessionOptionValueFactory.makeSessionOptionValue((Long) value);
    }
    if (expectedType == Double.class) {
      return SessionOptionValueFactory.makeSessionOptionValue((Double) value);
    }
    return SessionOptionValueFactory.makeSessionOptionValue((String) value);
  }

  /** Check the Flight type before converting a boolean or string list to its string form. */
  static <T> T getOption(
      TypedKey<T> key, String name, Class<?> expectedType, Map<String, SessionOptionValue> options)
      throws AdbcException {
    final SessionOptionValue value = options.get(name);
    final Object raw = value == null ? null : value.acceptVisitor(TO_JAVA);
    if (raw == null) {
      throw new AdbcException(
          "[Flight SQL] Session option not found: " + name,
          null,
          AdbcStatusCode.NOT_FOUND,
          null,
          0);
    }
    if (!expectedType.isInstance(raw)) {
      throw typeMismatch(name, raw, expectedType);
    }
    if (key.getType() == String.class) {
      if (raw instanceof Boolean) {
        return key.cast(raw.toString());
      }
      if (raw instanceof String[]) {
        try {
          return key.cast(MAPPER.writeValueAsString(raw));
        } catch (JsonProcessingException e) {
          throw AdbcException.internal(
                  "[Flight SQL] Failed to serialize string list option as JSON")
              .withCause(e);
        }
      }
    }
    return key.cast(raw);
  }

  private static AdbcException typeMismatch(String optionName, Object raw, Class<?> expectedType) {
    return new AdbcException(
        "[Flight SQL] Session option '"
            + optionName
            + "' has type "
            + raw.getClass().getSimpleName()
            + ", not "
            + expectedType.getSimpleName(),
        null,
        AdbcStatusCode.NOT_FOUND,
        null,
        0);
  }

  /** Match the exact string values and error code of the Go Flight SQL driver. */
  private static boolean parseStrictBoolean(String s, String optionName) throws AdbcException {
    if ("true".equals(s)) {
      return true;
    }
    if ("false".equals(s)) {
      return false;
    }
    throw AdbcException.notImplemented(
        "[Flight SQL] Expected 'true' or 'false' for boolean session option '" + optionName + "'");
  }

  private FlightSqlSessionUtil() {}
}
