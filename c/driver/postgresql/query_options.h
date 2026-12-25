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

#include <optional>
#include <string_view>

#include <arrow-adbc/adbc.h>

#include "type_options.h"

namespace adbcpq {

struct QueryOptions {
  InferSchemaOptions infer_schema;
  ConvertOptions convert;

  std::optional<std::string_view> Find(std::string_view key) const {
    if (key == "adbc.postgresql.query.number_type") {
      switch (infer_schema.number_type) {
        case NumberType::kString:
          return "string";
        case NumberType::kDecimal:
          return "decimal";
        case NumberType::kFloat64:
          return "float64";
      }
    } else if (key == "adbc.postgresql.query.number_unbounded_type") {
      return infer_schema.number_unbounded_type == NumberUnboundedType::kFloat64
                 ? "float64"
                 : "string";
    } else if (key == "adbc.postgresql.query.number_nan_behavior") {
      return convert.number_nan_behavior == NumberNanBehavior::kError ? "error" : "null";
    }
    return std::nullopt;
  }

  AdbcStatusCode Set(std::string_view key, const char* value) {
    const std::string_view input = value ? value : "";
    if (key == "adbc.postgresql.query.number_type") {
      if (input == "string") {
        infer_schema.number_type = NumberType::kString;
      } else if (input == "decimal") {
        infer_schema.number_type = NumberType::kDecimal;
      } else if (input == "float64") {
        infer_schema.number_type = NumberType::kFloat64;
      } else {
        return ADBC_STATUS_INVALID_ARGUMENT;
      }
    } else if (key == "adbc.postgresql.query.number_unbounded_type") {
      if (input == "string") {
        infer_schema.number_unbounded_type = NumberUnboundedType::kString;
      } else if (input == "float64") {
        infer_schema.number_unbounded_type = NumberUnboundedType::kFloat64;
      } else {
        return ADBC_STATUS_INVALID_ARGUMENT;
      }
    } else if (key == "adbc.postgresql.query.number_nan_behavior") {
      if (input == "error") {
        convert.number_nan_behavior = NumberNanBehavior::kError;
      } else if (input == "null") {
        convert.number_nan_behavior = NumberNanBehavior::kNull;
      } else {
        return ADBC_STATUS_INVALID_ARGUMENT;
      }
    } else {
      return ADBC_STATUS_NOT_FOUND;
    }
    return ADBC_STATUS_OK;
  }
};

}  // namespace adbcpq
