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

// SqlInfo identifiers from Apache Arrow format/FlightSql.proto.
#define ADBC_INFO_SQL_DDL_CATALOG 500
#define ADBC_INFO_SQL_DDL_SCHEMA 501
#define ADBC_INFO_SQL_DDL_TABLE 502
#define ADBC_INFO_SQL_IDENTIFIER_CASE 503
#define ADBC_INFO_SQL_IDENTIFIER_QUOTE_CHAR 504
#define ADBC_INFO_SQL_QUOTED_IDENTIFIER_CASE 505
#define ADBC_INFO_SQL_ALL_TABLES_ARE_SELECTABLE 506
#define ADBC_INFO_SQL_NULL_ORDERING 507
#define ADBC_INFO_SQL_KEYWORDS 508
#define ADBC_INFO_SQL_NUMERIC_FUNCTIONS 509
#define ADBC_INFO_SQL_STRING_FUNCTIONS 510
#define ADBC_INFO_SQL_SYSTEM_FUNCTIONS 511
#define ADBC_INFO_SQL_DATETIME_FUNCTIONS 512
#define ADBC_INFO_SQL_SEARCH_STRING_ESCAPE 513
#define ADBC_INFO_SQL_EXTRA_NAME_CHARACTERS 514
#define ADBC_INFO_SQL_SUPPORTS_COLUMN_ALIASING 515
#define ADBC_INFO_SQL_NULL_PLUS_NULL_IS_NULL 516
#define ADBC_INFO_SQL_SUPPORTS_CONVERT 517
#define ADBC_INFO_SQL_SUPPORTS_TABLE_CORRELATION_NAMES 518
#define ADBC_INFO_SQL_SUPPORTS_DIFFERENT_TABLE_CORRELATION_NAMES 519
#define ADBC_INFO_SQL_SUPPORTS_EXPRESSIONS_IN_ORDER_BY 520
#define ADBC_INFO_SQL_SUPPORTS_ORDER_BY_UNRELATED 521
#define ADBC_INFO_SQL_SUPPORTED_GROUP_BY 522
#define ADBC_INFO_SQL_SUPPORTS_LIKE_ESCAPE_CLAUSE 523
#define ADBC_INFO_SQL_SUPPORTS_NON_NULLABLE_COLUMNS 524
#define ADBC_INFO_SQL_SUPPORTED_GRAMMAR 525
#define ADBC_INFO_SQL_ANSI92_SUPPORTED_LEVEL 526
#define ADBC_INFO_SQL_SUPPORTS_INTEGRITY_ENHANCEMENT_FACILITY 527
#define ADBC_INFO_SQL_OUTER_JOINS_SUPPORT_LEVEL 528
#define ADBC_INFO_SQL_SCHEMA_TERM 529
#define ADBC_INFO_SQL_PROCEDURE_TERM 530
#define ADBC_INFO_SQL_CATALOG_TERM 531
#define ADBC_INFO_SQL_CATALOG_AT_START 532
#define ADBC_INFO_SQL_SCHEMAS_SUPPORTED_ACTIONS 533
#define ADBC_INFO_SQL_CATALOGS_SUPPORTED_ACTIONS 534
#define ADBC_INFO_SQL_SUPPORTED_POSITIONED_COMMANDS 535
#define ADBC_INFO_SQL_SELECT_FOR_UPDATE_SUPPORTED 536
#define ADBC_INFO_SQL_STORED_PROCEDURES_SUPPORTED 537
#define ADBC_INFO_SQL_SUPPORTED_SUBQUERIES 538
#define ADBC_INFO_SQL_CORRELATED_SUBQUERIES_SUPPORTED 539
#define ADBC_INFO_SQL_SUPPORTED_UNIONS 540
#define ADBC_INFO_SQL_MAX_BINARY_LITERAL_LENGTH 541
#define ADBC_INFO_SQL_MAX_CHAR_LITERAL_LENGTH 542
#define ADBC_INFO_SQL_MAX_COLUMN_NAME_LENGTH 543
#define ADBC_INFO_SQL_MAX_COLUMNS_IN_GROUP_BY 544
#define ADBC_INFO_SQL_MAX_COLUMNS_IN_INDEX 545
#define ADBC_INFO_SQL_MAX_COLUMNS_IN_ORDER_BY 546
#define ADBC_INFO_SQL_MAX_COLUMNS_IN_SELECT 547
#define ADBC_INFO_SQL_MAX_COLUMNS_IN_TABLE 548
#define ADBC_INFO_SQL_MAX_CONNECTIONS 549
#define ADBC_INFO_SQL_MAX_CURSOR_NAME_LENGTH 550
#define ADBC_INFO_SQL_MAX_INDEX_LENGTH 551
#define ADBC_INFO_SQL_DB_SCHEMA_NAME_LENGTH 552
#define ADBC_INFO_SQL_MAX_PROCEDURE_NAME_LENGTH 553
#define ADBC_INFO_SQL_MAX_CATALOG_NAME_LENGTH 554
#define ADBC_INFO_SQL_MAX_ROW_SIZE 555
#define ADBC_INFO_SQL_MAX_ROW_SIZE_INCLUDES_BLOBS 556
#define ADBC_INFO_SQL_MAX_STATEMENT_LENGTH 557
#define ADBC_INFO_SQL_MAX_STATEMENTS 558
#define ADBC_INFO_SQL_MAX_TABLE_NAME_LENGTH 559
#define ADBC_INFO_SQL_MAX_TABLES_IN_SELECT 560
#define ADBC_INFO_SQL_MAX_USERNAME_LENGTH 561
#define ADBC_INFO_SQL_DEFAULT_TRANSACTION_ISOLATION 562
#define ADBC_INFO_SQL_TRANSACTIONS_SUPPORTED 563
#define ADBC_INFO_SQL_SUPPORTED_TRANSACTIONS_ISOLATION_LEVELS 564
#define ADBC_INFO_SQL_DATA_DEFINITION_CAUSES_TRANSACTION_COMMIT 565
#define ADBC_INFO_SQL_DATA_DEFINITIONS_IN_TRANSACTIONS_IGNORED 566
#define ADBC_INFO_SQL_SUPPORTED_RESULT_SET_TYPES 567
#define ADBC_INFO_SQL_SUPPORTED_CONCURRENCIES_FOR_RESULT_SET_UNSPECIFIED 568
#define ADBC_INFO_SQL_SUPPORTED_CONCURRENCIES_FOR_RESULT_SET_FORWARD_ONLY 569
#define ADBC_INFO_SQL_SUPPORTED_CONCURRENCIES_FOR_RESULT_SET_SCROLL_SENSITIVE 570
#define ADBC_INFO_SQL_SUPPORTED_CONCURRENCIES_FOR_RESULT_SET_SCROLL_INSENSITIVE 571
#define ADBC_INFO_SQL_BATCH_UPDATES_SUPPORTED 572
#define ADBC_INFO_SQL_SAVEPOINTS_SUPPORTED 573
#define ADBC_INFO_SQL_NAMED_PARAMETERS_SUPPORTED 574
#define ADBC_INFO_SQL_LOCATORS_UPDATE_COPY 575
#define ADBC_INFO_SQL_STORED_FUNCTIONS_USING_CALL_SYNTAX_SUPPORTED 576
#define ADBC_INFO_SQL_SUBSTRAIT_DIALECT 577
#define ADBC_INFO_SQL_SUBSTRAIT_DIALECT_HASH 578

#ifdef __cplusplus
#include <cstdint>

namespace adbc::driver {

// Apache Arrow format/FlightSql.proto. Entries marked provisional come from
// https://github.com/apache/arrow/pull/56274.
enum class XdbcDataType : int16_t {
  kUnknown = 0,
  kChar = 1,
  kNumeric = 2,
  kDecimal = 3,
  kInteger = 4,
  kSmallint = 5,
  kFloat = 6,
  kReal = 7,
  kDouble = 8,
  kDatetime = 9,
  kInterval = 10,
  kVarchar = 12,
  kBoolean = 16,   // Provisional
  kStruct = 17,    // Provisional
  kRow = 19,       // Provisional
  kArray = 50,     // Provisional
  kMultiset = 55,  // Provisional
  kDate = 91,
  kTime = 92,
  kTimestamp = 93,
  kXml = 2009,       // Provisional
  kDecfloat = 2015,  // Provisional
  kJson = 2016,      // Provisional
  kLongvarchar = -1,
  kBinary = -2,
  kVarbinary = -3,
  kLongvarbinary = -4,
  kBigint = -5,
  kTinyint = -6,
  kBit = -7,
  kWchar = -8,
  kWvarchar = -9,
  kUuid = -11,          // Provisional
  kWlongvarchar = -10,  // Provisional
  kMap = -16384,        // Provisional
};

// Datetime and interval subcodes share values. Interpret them according to
// the corresponding XdbcDataType.
enum class XdbcDatetimeSubcode : int16_t {
  kUnknown = 0,
  kYear = 1,
  kDate = 1,
  kTime = 2,
  kMonth = 2,
  kTimestamp = 3,
  kDay = 3,
  kTimeWithTimezone = 4,
  kHour = 4,
  kTimestampWithTimezone = 5,
  kMinute = 5,
  kSecond = 6,
  kYearToMonth = 7,
  kDayToHour = 8,
  kDayToMinute = 9,
  kDayToSecond = 10,
  kHourToMinute = 11,
  kHourToSecond = 12,
  kMinuteToSecond = 13,
  kIntervalYear = 101,
  kIntervalMonth = 102,
  kIntervalDay = 103,
  kIntervalHour = 104,
  kIntervalMinute = 105,
  kIntervalSecond = 106,
  kIntervalYearToMonth = 107,
  kIntervalDayToHour = 108,
  kIntervalDayToMinute = 109,
  kIntervalDayToSecond = 110,
  kIntervalHourToMinute = 111,
  kIntervalHourToSecond = 112,
  kIntervalMinuteToSecond = 113,
};

}  // namespace adbc::driver
#endif  // __cplusplus
