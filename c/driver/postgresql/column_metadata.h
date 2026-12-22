// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

#include "driver/framework/objects.h"
#include "driver/framework/xdbc.h"

namespace adbcpq {

// PostgreSQL interval typmods encode a mask of datetime fields in the
// upper half. Flight SQL interval subcodes follow SQL_CODE_YEAR etc.
inline adbc::driver::XdbcDatetimeSubcode IntervalSubcode(int32_t modifier) {
  using adbc::driver::XdbcDatetimeSubcode;
  constexpr int month = 1 << 1, year = 1 << 2, day = 1 << 3;
  constexpr int hour = 1 << 10, minute = 1 << 11, second = 1 << 12;
  switch (static_cast<uint32_t>(modifier) >> 16) {
    case year:
      return XdbcDatetimeSubcode::kYear;
    case month:
      return XdbcDatetimeSubcode::kMonth;
    case day:
      return XdbcDatetimeSubcode::kDay;
    case hour:
      return XdbcDatetimeSubcode::kHour;
    case minute:
      return XdbcDatetimeSubcode::kMinute;
    case second:
      return XdbcDatetimeSubcode::kSecond;
    case year | month:
      return XdbcDatetimeSubcode::kYearToMonth;
    case day | hour:
      return XdbcDatetimeSubcode::kDayToHour;
    case day | hour | minute:
      return XdbcDatetimeSubcode::kDayToMinute;
    case day | hour | minute | second:
      return XdbcDatetimeSubcode::kDayToSecond;
    case hour | minute:
      return XdbcDatetimeSubcode::kHourToMinute;
    case hour | minute | second:
      return XdbcDatetimeSubcode::kHourToSecond;
    case minute | second:
      return XdbcDatetimeSubcode::kMinuteToSecond;
    default:
      return XdbcDatetimeSubcode::kUnknown;
  }
}

// Keep the declared identity separate from the resolved base or element type.
// Sizes follow pgJDBC TypeInfoCache.getPrecision and getDisplaySize.
inline adbc::driver::GetObjectsHelper::ColumnXdbc ColumnMetadata(
    uint32_t oid, std::string_view name, std::string_view base, std::string_view kind,
    int32_t modifier, bool array) {
  using adbc::driver::XdbcDataType;
  using adbc::driver::XdbcDatetimeSubcode;

  adbc::driver::GetObjectsHelper::ColumnXdbc out;
  if (oid <= INT16_MAX) out.xdbc_data_type = static_cast<int16_t>(oid);
  out.xdbc_type_name = name;
  out.xdbc_column_size = INT32_MAX;
  auto& size = out.xdbc_column_size;
  auto& scale = out.xdbc_decimal_digits;
  std::optional<XdbcDatetimeSubcode> sub;
  XdbcDataType type = XdbcDataType::kUnknown;
  if (kind == "c") {
    type = XdbcDataType::kStruct;
  } else if (kind == "e" || base == "text" || base == "name") {
    type = XdbcDataType::kVarchar;
  } else if (base == "int2" || base == "int4" || base == "int8" || base == "oid") {
    type = base == "int2"   ? XdbcDataType::kSmallint
           : base == "int4" ? XdbcDataType::kInteger
                            : XdbcDataType::kBigint;
    size = base == "int2" ? 5 : base == "int8" ? 19 : 10;
    scale = 0;
  } else if (base == "float4" || base == "float8") {
    type = base == "float4" ? XdbcDataType::kReal : XdbcDataType::kDouble;
    size = base == "float4" ? 8 : 17;
  } else if (base == "numeric") {
    type = XdbcDataType::kNumeric;
    size = 0;
    if (modifier >= 4) {
      const int32_t packed = modifier - 4;
      size = packed >> 16;
      // Sign extend PostgreSQL's 11-bit numeric scale.
      scale = ((packed & 0x7ff) ^ 0x400) - 0x400;
    }
  } else if (base == "money") {
    type = XdbcDataType::kDecimal;
  } else if (base == "bool" || base == "char") {
    type = base == "bool" ? XdbcDataType::kBoolean : XdbcDataType::kChar;
    size = 1;
  } else if (base == "varchar" || base == "bpchar") {
    type = base == "varchar" ? XdbcDataType::kVarchar : XdbcDataType::kChar;
    if (modifier >= 4) size = modifier - 4;
  } else if (base == "bit" || base == "varbit") {
    type = XdbcDataType::kBit;
    if (modifier >= 0) size = modifier;
  } else if (base == "bytea") {
    type = XdbcDataType::kVarbinary;
  } else if (base == "uuid") {
    type = XdbcDataType::kUuid;
  } else if (base == "xml") {
    type = XdbcDataType::kXml;
  } else if (base == "json" || base == "jsonb") {
    type = XdbcDataType::kJson;
  } else if (base == "date") {
    type = XdbcDataType::kDatetime;
    sub = XdbcDatetimeSubcode::kDate;
    size = 13;
  } else if (base == "time" || base == "timetz" || base == "timestamp" ||
             base == "timestamptz") {
    type = XdbcDataType::kDatetime;
    const bool time = base == "time" || base == "timetz";
    const bool zone = base == "timetz" || base == "timestamptz";
    sub = time ? (zone ? XdbcDatetimeSubcode::kTimeWithTimezone
                       : XdbcDatetimeSubcode::kTime)
               : (zone ? XdbcDatetimeSubcode::kTimestampWithTimezone
                       : XdbcDatetimeSubcode::kTimestamp);
    scale = modifier < 0 ? 6 : modifier;
    // pgJDBC budgets two fractional digits for precision one.
    const int fraction = *scale == 0 ? 0 : *scale == 1 ? 3 : *scale + 1;
    size = (time ? 8 : 22) + (zone ? 6 : 0) + fraction;
  } else if (base == "interval") {
    type = XdbcDataType::kInterval;
    size = 49;
    sub = IntervalSubcode(modifier);
    if (*sub == XdbcDatetimeSubcode::kUnknown || *sub == XdbcDatetimeSubcode::kSecond ||
        *sub == XdbcDatetimeSubcode::kDayToSecond ||
        *sub == XdbcDatetimeSubcode::kHourToSecond ||
        *sub == XdbcDatetimeSubcode::kMinuteToSecond) {
      const int precision = modifier & 0xffff;
      scale = precision == 0xffff ? 6 : precision;
    }
  }
  if (array) {
    type = XdbcDataType::kArray;
    scale.reset();
    sub.reset();
  }
  if (sub) out.xdbc_datetime_sub = static_cast<int16_t>(*sub);
  out.xdbc_sql_data_type = static_cast<int16_t>(type);
  return out;
}
}  // namespace adbcpq
