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

#include <string>

namespace adbcpq {

/// \brief What Arrow type to use for Postgres NUMBER with specified precision.
enum class NumberType {
  // Convert to string with arrow.opaque
  kString,
  // Convert to decimal128/decimal256
  kDecimal,
  // Convert to float64
  kFloat64,
};

/// \brief What Arrow type to use for Postgres NUMBER with no specified precision, or a
///   precision that cannot be represented in Arrow.
enum class NumberUnboundedType {
  kString,
  kFloat64,
};

/// \brief When reading Postgres NUMBER into decimal or float, what to do with NaN values
///   (either error, or substitute null).
enum class NumberNanBehavior { kError, kNull };

/// \brief Options for inferring an Arrow schema from Postgres types.
struct InferSchemaOptions {
  std::string vendor_name = "PostgreSQL";
  NumberType number_type = NumberType::kString;
  NumberUnboundedType number_unbounded_type = NumberUnboundedType::kString;

  NumberType ResolveNumberType(int precision) const {
    const auto unbounded = number_unbounded_type == NumberUnboundedType::kFloat64
                               ? NumberType::kFloat64
                               : NumberType::kString;
    if (precision == 0) {
      return unbounded;
    }

    switch (number_type) {
      case NumberType::kString:
        [[fallthrough]];
      case NumberType::kFloat64:
        return number_type;
      case NumberType::kDecimal:
        // Decimal256 supports at most 76 digits.
        return precision <= 76 ? NumberType::kDecimal : unbounded;
    }
    return unbounded;
  }
};

/// \brief Options for converting Postgres values to Arrow values.
struct ConvertOptions {
  NumberNanBehavior number_nan_behavior = NumberNanBehavior::kError;
};

}  // namespace adbcpq
