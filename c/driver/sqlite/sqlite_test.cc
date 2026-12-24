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

#include <clocale>
#include <cstdlib>
#include <cstring>
#include <filesystem>  // NOLINT [build/c++17]
#include <limits>
#include <memory>
#include <optional>
#include <regex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <arrow-adbc/adbc.h>
#include <gmock/gmock-matchers.h>
#include <gtest/gtest-matchers.h>
#include <gtest/gtest-param-test.h>
#include <gtest/gtest.h>
#include <nanoarrow/nanoarrow.h>

#include "statement_reader.h"
#include "validation/adbc_validation.h"
#include "validation/adbc_validation_util.h"

// -- ADBC Test Suite ------------------------------------------------

class SqliteQuirks : public adbc_validation::DriverQuirks {
 public:
  AdbcStatusCode SetupDatabase(struct AdbcDatabase* database,
                               struct AdbcError* error) const override {
    // Shared DB required for transaction tests
    return AdbcDatabaseSetOption(
        database, "uri", "file:Sqlite_Transactions?mode=memory&cache=shared", error);
  }

  AdbcStatusCode DropTable(struct AdbcConnection* connection, const std::string& name,
                           struct AdbcError* error) const override {
    adbc_validation::Handle<struct AdbcStatement> statement;
    RAISE_ADBC(AdbcStatementNew(connection, &statement.value, error));

    std::string query = "DROP TABLE IF EXISTS \"" + name + "\"";
    RAISE_ADBC(AdbcStatementSetSqlQuery(&statement.value, query.c_str(), error));
    RAISE_ADBC(AdbcStatementExecuteQuery(&statement.value, nullptr, nullptr, error));
    return AdbcStatementRelease(&statement.value, error);
  }

  AdbcStatusCode DropTempTable(struct AdbcConnection* connection, const std::string& name,
                               struct AdbcError* error) const override {
    adbc_validation::Handle<struct AdbcStatement> statement;
    RAISE_ADBC(AdbcStatementNew(connection, &statement.value, error));

    std::string query = "DROP TABLE IF EXISTS temp . \"" + name + "\"";
    RAISE_ADBC(AdbcStatementSetSqlQuery(&statement.value, query.c_str(), error));
    RAISE_ADBC(AdbcStatementExecuteQuery(&statement.value, nullptr, nullptr, error));
    return AdbcStatementRelease(&statement.value, error);
  }

  std::string BindParameter(int index) const override { return "?"; }

  ArrowType IngestSelectRoundTripType(ArrowType ingest_type) const override {
    switch (ingest_type) {
      case NANOARROW_TYPE_BOOL:
      case NANOARROW_TYPE_INT8:
      case NANOARROW_TYPE_INT16:
      case NANOARROW_TYPE_INT32:
      case NANOARROW_TYPE_INT64:
      case NANOARROW_TYPE_UINT8:
      case NANOARROW_TYPE_UINT16:
      case NANOARROW_TYPE_UINT32:
      case NANOARROW_TYPE_UINT64:
        return NANOARROW_TYPE_INT64;
      case NANOARROW_TYPE_HALF_FLOAT:
      case NANOARROW_TYPE_FLOAT:
        return NANOARROW_TYPE_DOUBLE;
      case NANOARROW_TYPE_LARGE_STRING:
      case NANOARROW_TYPE_STRING_VIEW:
        return NANOARROW_TYPE_STRING;
      case NANOARROW_TYPE_LARGE_BINARY:
      case NANOARROW_TYPE_FIXED_SIZE_BINARY:
      case NANOARROW_TYPE_BINARY_VIEW:
        return NANOARROW_TYPE_BINARY;
      case NANOARROW_TYPE_DATE32:
      case NANOARROW_TYPE_TIMESTAMP:
        return NANOARROW_TYPE_STRING;
      default:
        return ingest_type;
    }
  }

  std::optional<std::string> PrimaryKeyTableDdl(std::string_view name) const override {
    std::string ddl = "CREATE TABLE ";
    ddl += name;
    ddl += " (id INTEGER PRIMARY KEY)";
    return ddl;
  }

  std::optional<std::string> PrimaryKeyIngestTableDdl(
      std::string_view name) const override {
    std::string ddl = "CREATE TABLE ";
    ddl += name;
    ddl += " (id INTEGER PRIMARY KEY, value BIGINT)";
    return ddl;
  }

  std::optional<std::string> CompositePrimaryKeyTableDdl(
      std::string_view name) const override {
    std::string ddl = "CREATE TABLE ";
    ddl += name;
    ddl += " (id_primary_col1 INTEGER, id_primary_col2 INTEGER,";
    ddl += " PRIMARY KEY (id_primary_col1, id_primary_col2));";
    return ddl;
  }

  std::optional<std::string> ForeignKeyChildTableDdl(
      std::string_view child_name, std::string_view parent_name_1,
      std::string_view parent_name_2) const override {
    std::string ddl = "CREATE TABLE ";
    ddl += child_name;
    ddl += " (id_child_col1 INTEGER PRIMARY KEY,";
    ddl += " id_child_col2 INTEGER,";
    ddl += " id_child_col3 INTEGER,";
    ddl += " FOREIGN KEY (id_child_col3) REFERENCES ";
    ddl += parent_name_1;
    ddl += " (id),";
    ddl += " FOREIGN KEY (id_child_col1, id_child_col2) REFERENCES ";
    ddl += parent_name_2;
    ddl += " (id_primary_col1, id_primary_col2));";
    return ddl;
  }

  bool supports_bulk_ingest(const char* mode) const override { return true; }
  bool supports_bulk_ingest_catalog() const override { return true; }
  bool supports_bulk_ingest_temporary() const override { return true; }
  bool supports_concurrent_statements() const override { return true; }
  bool supports_metadata_current_catalog() const override { return true; }
  bool supports_metadata_current_db_schema() const override { return true; }
  bool supports_get_option() const override { return true; }
  std::optional<adbc_validation::SqlInfoValue> supports_get_sql_info(
      uint32_t info_code) const override {
    switch (info_code) {
      case ADBC_INFO_DRIVER_NAME:
        return "ADBC SQLite Driver";
      case ADBC_INFO_DRIVER_VERSION:
        return "v1.";
      case ADBC_INFO_VENDOR_NAME:
        return "SQLite";
      case ADBC_INFO_VENDOR_VERSION:
        return "3.";
      case ADBC_INFO_DRIVER_ADBC_VERSION:
        return ADBC_VERSION_1_1_0;
      default:
        return std::nullopt;
    }
  }

  std::string catalog() const override { return "main"; }
  std::string db_schema() const override { return ""; }
};

class SqliteDatabaseTest : public ::testing::Test, public adbc_validation::DatabaseTest {
 public:
  const adbc_validation::DriverQuirks* quirks() const override { return &quirks_; }
  void SetUp() override { ASSERT_NO_FATAL_FAILURE(SetUpTest()); }
  void TearDown() override { ASSERT_NO_FATAL_FAILURE(TearDownTest()); }

 protected:
  SqliteQuirks quirks_;
};
ADBCV_TEST_DATABASE(SqliteDatabaseTest)

class SqliteConnectionTest : public ::testing::Test,
                             public adbc_validation::ConnectionTest {
 public:
  const adbc_validation::DriverQuirks* quirks() const override { return &quirks_; }
  void SetUp() override { ASSERT_NO_FATAL_FAILURE(SetUpTest()); }
  void TearDown() override { ASSERT_NO_FATAL_FAILURE(TearDownTest()); }

 protected:
  SqliteQuirks quirks_;
};
ADBCV_TEST_CONNECTION(SqliteConnectionTest)

TEST_F(SqliteConnectionTest, ExtensionLoading) {
#if defined(ADBC_SQLITE_WITH_NO_LOAD_EXTENSION)
  GTEST_SKIP() << "Linking to SQLite without extension loading";
#endif

  ASSERT_THAT(AdbcConnectionNew(&connection, &error),
              adbc_validation::IsOkStatus(&error));

  // Can't enable here, or set either option
  ASSERT_THAT(AdbcConnectionSetOption(&connection, "adbc.sqlite.load_extension.enabled",
                                      "true", &error),
              adbc_validation::IsStatus(ADBC_STATUS_INVALID_STATE, &error));
  ASSERT_THAT(AdbcConnectionSetOption(&connection, "adbc.sqlite.load_extension.path",
                                      "libsqlitezstd.so", &error),
              adbc_validation::IsStatus(ADBC_STATUS_INVALID_STATE, &error));
  ASSERT_THAT(
      AdbcConnectionSetOption(&connection, "adbc.sqlite.load_extension.entrypoint",
                              "entrypoint", &error),
      adbc_validation::IsStatus(ADBC_STATUS_INVALID_STATE, &error));

  ASSERT_THAT(AdbcConnectionInit(&connection, &database, &error),
              adbc_validation::IsOkStatus(&error));

  // Can't set entrypoint before path
  ASSERT_THAT(
      AdbcConnectionSetOption(&connection, "adbc.sqlite.load_extension.entrypoint",
                              "entrypoint", &error),
      adbc_validation::IsStatus(ADBC_STATUS_INVALID_STATE, &error));

  // path can't be null
  ASSERT_THAT(AdbcConnectionSetOption(&connection, "adbc.sqlite.load_extension.path",
                                      nullptr, &error),
              adbc_validation::IsStatus(ADBC_STATUS_INVALID_ARGUMENT, &error));

  // Shouldn't work unless enabled
  ASSERT_THAT(AdbcConnectionSetOption(&connection, "adbc.sqlite.load_extension.path",
                                      "doesnotexist", &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcConnectionSetOption(
                  &connection, "adbc.sqlite.load_extension.entrypoint", nullptr, &error),
              adbc_validation::IsStatus(ADBC_STATUS_UNKNOWN, &error));

  ASSERT_THAT(AdbcConnectionSetOption(&connection, "adbc.sqlite.load_extension.enabled",
                                      "invalid", &error),
              adbc_validation::IsStatus(ADBC_STATUS_INVALID_ARGUMENT, &error));

  ASSERT_THAT(AdbcConnectionSetOption(&connection, "adbc.sqlite.load_extension.enabled",
                                      "false", &error),
              adbc_validation::IsOkStatus(&error));

  ASSERT_THAT(AdbcConnectionSetOption(&connection, "adbc.sqlite.load_extension.enabled",
                                      "true", &error),
              adbc_validation::IsOkStatus(&error));

  // Now enabled, but the extension doesn't exist anyways
  ASSERT_THAT(AdbcConnectionSetOption(&connection, "adbc.sqlite.load_extension.path",
                                      "doesnotexist", &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcConnectionSetOption(
                  &connection, "adbc.sqlite.load_extension.entrypoint", nullptr, &error),
              adbc_validation::IsStatus(ADBC_STATUS_UNKNOWN, &error));

  ASSERT_THAT(AdbcConnectionRelease(&connection, &error),
              adbc_validation::IsOkStatus(&error));
}

TEST_F(SqliteConnectionTest, GetInfoMetadata) {
  ASSERT_THAT(AdbcConnectionNew(&connection, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcConnectionInit(&connection, &database, &error),
              adbc_validation::IsOkStatus(&error));

  adbc_validation::StreamReader reader;
  std::vector<uint32_t> info = {
      ADBC_INFO_DRIVER_NAME, ADBC_INFO_DRIVER_VERSION, ADBC_INFO_DRIVER_ADBC_VERSION,
      ADBC_INFO_VENDOR_NAME, ADBC_INFO_VENDOR_VERSION,
  };
  ASSERT_THAT(AdbcConnectionGetInfo(&connection, info.data(), info.size(),
                                    &reader.stream.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_NO_FATAL_FAILURE(reader.GetSchema());

  std::vector<uint32_t> seen;
  while (true) {
    ASSERT_NO_FATAL_FAILURE(reader.Next());
    if (!reader.array->release) break;

    for (int64_t row = 0; row < reader.array->length; row++) {
      ASSERT_FALSE(ArrowArrayViewIsNull(reader.array_view->children[0], row));
      const uint32_t code =
          reader.array_view->children[0]->buffer_views[1].data.as_uint32[row];
      const uint32_t offset =
          reader.array_view->children[1]->buffer_views[1].data.as_int32[row];
      seen.push_back(code);

      struct ArrowArrayView* str_child = reader.array_view->children[1]->children[0];
      struct ArrowArrayView* int_child = reader.array_view->children[1]->children[2];
      switch (code) {
        case ADBC_INFO_DRIVER_NAME: {
          ArrowStringView val = ArrowArrayViewGetStringUnsafe(str_child, offset);
          EXPECT_EQ("ADBC SQLite Driver", std::string(val.data, val.size_bytes));
          break;
        }
        case ADBC_INFO_DRIVER_VERSION: {
          ArrowStringView val = ArrowArrayViewGetStringUnsafe(str_child, offset);
          EXPECT_TRUE(
              std::regex_match(std::string(val.data, val.size_bytes),
                               std::regex("v[0-9]+\\.[0-9]+\\.[0-9]+(-SNAPSHOT)?")));
          break;
        }
        case ADBC_INFO_VENDOR_NAME: {
          ArrowStringView val = ArrowArrayViewGetStringUnsafe(str_child, offset);
          EXPECT_EQ("SQLite", std::string(val.data, val.size_bytes));
          break;
        }
        case ADBC_INFO_VENDOR_VERSION: {
          ArrowStringView val = ArrowArrayViewGetStringUnsafe(str_child, offset);
          EXPECT_THAT(std::string(val.data, val.size_bytes),
                      ::testing::MatchesRegex("3\\..*"));
          break;
        }
        case ADBC_INFO_DRIVER_ADBC_VERSION: {
          EXPECT_EQ(ADBC_VERSION_1_1_0, ArrowArrayViewGetIntUnsafe(int_child, offset));
          break;
        }
        default:
          // Ignored
          break;
      }
    }
  }
  ASSERT_THAT(seen, ::testing::UnorderedElementsAreArray(info));
}

TEST(SqliteUriWrapper, InMemory) {
  struct AdbcError error = {};
  adbc_validation::Handle<struct AdbcDatabase> database;
  adbc_validation::Handle<struct AdbcConnection> connection;

  constexpr std::string_view kUri = "sqlite://:memory:";

  ASSERT_THAT(AdbcDatabaseNew(&database.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcDatabaseSetOption(&database.value, "uri", kUri.data(), &error),
              adbc_validation::IsOkStatus(&error));

  char value[sizeof("sqlite://:memory:")] = {};
  size_t length = sizeof(value);
  ASSERT_THAT(AdbcDatabaseGetOption(&database.value, "uri", value, &length, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_EQ(kUri.size() + 1, length);
  EXPECT_STREQ(kUri.data(), value);

  ASSERT_THAT(AdbcDatabaseInit(&database.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcConnectionNew(&connection.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcConnectionInit(&connection.value, &database.value, &error),
              adbc_validation::IsOkStatus(&error));

  adbc_validation::Handle<struct AdbcStatement> statement;
  ASSERT_THAT(AdbcStatementNew(&connection.value, &statement.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcStatementSetSqlQuery(
                  &statement.value, "CREATE TABLE uri_wrapper_test (x INTEGER)", &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcStatementExecuteQuery(&statement.value, nullptr, nullptr, &error),
              adbc_validation::IsOkStatus(&error));
}

TEST(SqliteUriWrapper, EmptyPayload) {
  struct AdbcError error = {};
  adbc_validation::Handle<struct AdbcDatabase> database;
  adbc_validation::Handle<struct AdbcConnection> connection;

  ASSERT_THAT(AdbcDatabaseNew(&database.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcDatabaseSetOption(&database.value, "uri", "sqlite://", &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcDatabaseInit(&database.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcConnectionNew(&connection.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcConnectionInit(&connection.value, &database.value, &error),
              adbc_validation::IsOkStatus(&error));

  adbc_validation::Handle<struct AdbcStatement> statement;
  ASSERT_THAT(AdbcStatementNew(&connection.value, &statement.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcStatementSetSqlQuery(
                  &statement.value, "CREATE TABLE uri_wrapper_test (x INTEGER)", &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcStatementExecuteQuery(&statement.value, nullptr, nullptr, &error),
              adbc_validation::IsOkStatus(&error));
}

TEST(SqliteUriWrapper, AbsolutePath) {
  const std::filesystem::path db_path =
      std::filesystem::temp_directory_path() / "sqlite_uri_wrapper_absolute_test.db";
  std::error_code ec;
  std::filesystem::remove(db_path, ec);
  ASSERT_FALSE(std::filesystem::exists(db_path));

  {
    struct AdbcError error = {};
    adbc_validation::Handle<struct AdbcDatabase> database;
    adbc_validation::Handle<struct AdbcConnection> connection;

    const std::string uri = "sqlite://" + db_path.string();

    ASSERT_THAT(AdbcDatabaseNew(&database.value, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcDatabaseSetOption(&database.value, "uri", uri.c_str(), &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcDatabaseInit(&database.value, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcConnectionNew(&connection.value, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcConnectionInit(&connection.value, &database.value, &error),
                adbc_validation::IsOkStatus(&error));

    adbc_validation::Handle<struct AdbcStatement> statement;
    ASSERT_THAT(AdbcStatementNew(&connection.value, &statement.value, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(
        AdbcStatementSetSqlQuery(&statement.value,
                                 "CREATE TABLE uri_wrapper_test (x INTEGER)", &error),
        adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcStatementExecuteQuery(&statement.value, nullptr, nullptr, &error),
                adbc_validation::IsOkStatus(&error));
  }

  EXPECT_TRUE(std::filesystem::exists(db_path));
  std::filesystem::remove(db_path, ec);
}

TEST(SqliteUriWrapper, SqliteUriFilename) {
  struct AdbcError error = {};
  adbc_validation::Handle<struct AdbcDatabase> database;
  adbc_validation::Handle<struct AdbcConnection> connection;

  ASSERT_THAT(AdbcDatabaseNew(&database.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcDatabaseSetOption(&database.value, "uri",
                                    "sqlite://:memory:?cache=shared", &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcDatabaseInit(&database.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcConnectionNew(&connection.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcConnectionInit(&connection.value, &database.value, &error),
              adbc_validation::IsOkStatus(&error));

  adbc_validation::Handle<struct AdbcStatement> statement;
  ASSERT_THAT(AdbcStatementNew(&connection.value, &statement.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcStatementSetSqlQuery(
                  &statement.value, "CREATE TABLE uri_wrapper_test (x INTEGER)", &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcStatementExecuteQuery(&statement.value, nullptr, nullptr, &error),
              adbc_validation::IsOkStatus(&error));
}

TEST(SqliteOptions, BatchRowsGetOption) {
  struct AdbcError error = ADBC_ERROR_INIT;
  adbc_validation::Handle<struct AdbcDatabase> database;
  adbc_validation::Handle<struct AdbcConnection> connection;
  adbc_validation::Handle<struct AdbcStatement> statement;
  constexpr const char* kBatchRows = "adbc.sqlite.query.batch_rows";

  ASSERT_THAT(AdbcDatabaseNew(&database.value, &error),
              adbc_validation::IsOkStatus(&error));

  int64_t int_value = 0;
  ASSERT_THAT(AdbcDatabaseGetOptionInt(&database.value, kBatchRows, &int_value, &error),
              adbc_validation::IsOkStatus(&error));
  EXPECT_EQ(1024, int_value);

  char too_small[2] = {'x', 'x'};
  size_t length = sizeof(too_small);
  ASSERT_THAT(
      AdbcDatabaseGetOption(&database.value, kBatchRows, too_small, &length, &error),
      adbc_validation::IsOkStatus(&error));
  EXPECT_EQ(5, length);
  EXPECT_THAT(too_small, ::testing::ElementsAre('x', 'x'));

  ASSERT_THAT(AdbcDatabaseSetOption(&database.value, kBatchRows, "41", &error),
              adbc_validation::IsOkStatus(&error));
  char string_value[3] = {};
  length = sizeof(string_value);
  ASSERT_THAT(
      AdbcDatabaseGetOption(&database.value, kBatchRows, string_value, &length, &error),
      adbc_validation::IsOkStatus(&error));
  EXPECT_EQ(3, length);
  EXPECT_STREQ("41", string_value);

  ASSERT_THAT(AdbcDatabaseInit(&database.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcConnectionNew(&connection.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcConnectionInit(&connection.value, &database.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(
      AdbcConnectionGetOptionInt(&connection.value, kBatchRows, &int_value, &error),
      adbc_validation::IsOkStatus(&error));
  EXPECT_EQ(41, int_value);

  ASSERT_THAT(AdbcStatementNew(&connection.value, &statement.value, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcStatementGetOptionInt(&statement.value, kBatchRows, &int_value, &error),
              adbc_validation::IsOkStatus(&error));
  EXPECT_EQ(41, int_value);

  ASSERT_THAT(AdbcStatementSetOptionInt(&statement.value, kBatchRows, 42, &error),
              adbc_validation::IsOkStatus(&error));
  char statement_value[3] = {};
  length = sizeof(statement_value);
  ASSERT_THAT(AdbcStatementGetOption(&statement.value, kBatchRows, statement_value,
                                     &length, &error),
              adbc_validation::IsOkStatus(&error));
  EXPECT_EQ(3, length);
  EXPECT_STREQ("42", statement_value);

  ASSERT_THAT(AdbcStatementSetOption(&statement.value, "adbc.statement.bind_by_name",
                                     ADBC_OPTION_VALUE_ENABLED, &error),
              adbc_validation::IsOkStatus(&error));
  char bind_by_name[sizeof(ADBC_OPTION_VALUE_ENABLED)] = {};
  length = sizeof(bind_by_name);
  ASSERT_THAT(AdbcStatementGetOption(&statement.value, "adbc.statement.bind_by_name",
                                     bind_by_name, &length, &error),
              adbc_validation::IsOkStatus(&error));
  EXPECT_STREQ(ADBC_OPTION_VALUE_ENABLED, bind_by_name);
}

class SqliteStatementTest : public ::testing::Test,
                            public adbc_validation::StatementTest {
 public:
  const adbc_validation::DriverQuirks* quirks() const override { return &quirks_; }
  void SetUp() override { ASSERT_NO_FATAL_FAILURE(SetUpTest()); }
  void TearDown() override { ASSERT_NO_FATAL_FAILURE(TearDownTest()); }

  void TestSqlIngestUInt64() {
    std::vector<std::optional<uint64_t>> values = {std::nullopt, 0, INT64_MAX};
    return TestSqlIngestType(NANOARROW_TYPE_UINT64, values, /*dictionary_encode*/ false);
  }

  void TestSqlIngestDuration() {
    GTEST_SKIP() << "Cannot ingest DURATION (not implemented)";
  }
  void TestSqlIngestInterval() {
    GTEST_SKIP() << "Cannot ingest Interval (not implemented)";
  }
  void TestSqlIngestListOfInt32() {
    GTEST_SKIP() << "Cannot ingest list<int32> (not implemented)";
  }
  void TestSqlIngestListOfString() {
    GTEST_SKIP() << "Cannot ingest list<string> (not implemented)";
  }

 protected:
  void ValidateIngestedTemporalData(struct ArrowArrayView* values, ArrowType type,
                                    enum ArrowTimeUnit unit,
                                    const char* timezone) override {
    switch (type) {
      case NANOARROW_TYPE_TIMESTAMP: {
        std::vector<std::optional<std::string>> expected;
        switch (unit) {
          case (NANOARROW_TIME_UNIT_SECOND):
            expected.insert(expected.end(),
                            {std::nullopt, "1969-12-31T23:59:18", "1970-01-01T00:00:00",
                             "1970-01-01T00:00:42"});
            break;
          case (NANOARROW_TIME_UNIT_MILLI):
            expected.insert(expected.end(),
                            {std::nullopt, "1969-12-31T23:59:59.958",
                             "1970-01-01T00:00:00.000", "1970-01-01T00:00:00.042"});
            break;
          case (NANOARROW_TIME_UNIT_MICRO):
            expected.insert(expected.end(),
                            {std::nullopt, "1969-12-31T23:59:59.999958",
                             "1970-01-01T00:00:00.000000", "1970-01-01T00:00:00.000042"});
            break;
          case (NANOARROW_TIME_UNIT_NANO):
            expected.insert(
                expected.end(),
                {std::nullopt, "1969-12-31T23:59:59.999999958",
                 "1970-01-01T00:00:00.000000000", "1970-01-01T00:00:00.000000042"});
            break;
        }
        ASSERT_NO_FATAL_FAILURE(
            adbc_validation::CompareArray<std::string>(values, expected));
        break;
      }
      default:
        FAIL() << "ValidateIngestedTemporalData not implemented for type " << type;
    }
  }

  SqliteQuirks quirks_;
};
ADBCV_TEST_STATEMENT(SqliteStatementTest)

TEST_F(SqliteStatementTest, SqlIngestRollback) {
  // Regression test for https://github.com/apache/arrow-adbc/issues/4828
  // A failed ingest shouldn't leave a dangling transaction
  ASSERT_THAT(quirks()->DropTable(&connection, "test_rollback", &error),
              adbc_validation::IsOkStatus(&error));

  std::string table = "test_rollback";
  adbc_validation::Handle<struct ArrowSchema> schema;
  adbc_validation::Handle<struct ArrowArray> array;
  struct ArrowError na_error;
  ASSERT_THAT(
      adbc_validation::MakeSchema(&schema.value, {{"index", NANOARROW_TYPE_INT64}}),
      adbc_validation::IsOkErrno());
  ASSERT_THAT((adbc_validation::MakeBatch<int64_t>(&schema.value, &array.value, &na_error,
                                                   {42, -42, std::nullopt})),
              adbc_validation::IsOkErrno(&na_error));

  ASSERT_THAT(AdbcStatementNew(&connection, &statement, &error),
              adbc_validation::IsOkStatus(&error));

  {
    int64_t txn_state = 0;
    ASSERT_THAT(AdbcConnectionGetOptionInt(&connection, "adbc.sqlite.txn_state",
                                           &txn_state, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_EQ(0, txn_state);
  }

  ASSERT_THAT(AdbcStatementSetOption(&statement, ADBC_INGEST_OPTION_TARGET_TABLE,
                                     table.c_str(), &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcStatementSetOption(&statement, ADBC_INGEST_OPTION_MODE,
                                     ADBC_INGEST_OPTION_MODE_APPEND, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcStatementBind(&statement, &array.value, &schema.value, &error),
              adbc_validation::IsOkStatus(&error));

  ASSERT_THAT(AdbcStatementExecuteQuery(&statement, nullptr, nullptr, &error),
              adbc_validation::IsStatus(ADBC_STATUS_INTERNAL, &error));

  {
    // Need to do something nontrivial for txn_state to be meaningful
    ASSERT_THAT(AdbcStatementSetSqlQuery(
                    &statement, "CREATE TABLE IF NOT EXISTS foobar (a INT)", &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcStatementExecuteQuery(&statement, nullptr, nullptr, &error),
                adbc_validation::IsOkStatus(&error));

    int64_t txn_state = 0;
    ASSERT_THAT(AdbcConnectionGetOptionInt(&connection, "adbc.sqlite.txn_state",
                                           &txn_state, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_EQ(0, txn_state);
  }
}

TEST_F(SqliteStatementTest, SqlIngestNameEscaping) {
  ASSERT_THAT(quirks()->DropTable(&connection, "test-table", &error),
              adbc_validation::IsOkStatus(&error));

  std::string table = "test-table";
  adbc_validation::Handle<struct ArrowSchema> schema;
  adbc_validation::Handle<struct ArrowArray> array;
  struct ArrowError na_error;
  ASSERT_THAT(
      adbc_validation::MakeSchema(&schema.value, {{"index", NANOARROW_TYPE_INT64},
                                                  {"create", NANOARROW_TYPE_STRING}}),
      adbc_validation::IsOkErrno());
  ASSERT_THAT((adbc_validation::MakeBatch<int64_t, std::string>(
                  &schema.value, &array.value, &na_error, {42, -42, std::nullopt},
                  {"foo", std::nullopt, ""})),
              adbc_validation::IsOkErrno(&na_error));

  ASSERT_THAT(AdbcStatementNew(&connection, &statement, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcStatementSetOption(&statement, ADBC_INGEST_OPTION_TARGET_TABLE,
                                     table.c_str(), &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcStatementBind(&statement, &array.value, &schema.value, &error),
              adbc_validation::IsOkStatus(&error));

  int64_t rows_affected = 0;
  ASSERT_THAT(AdbcStatementExecuteQuery(&statement, nullptr, &rows_affected, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_EQ(3, rows_affected);
}

TEST_F(SqliteStatementTest, RowsAffectedDdlAndDml) {
  ASSERT_THAT(AdbcStatementNew(&connection, &statement, &error),
              adbc_validation::IsOkStatus(&error));

  const std::vector<std::pair<const char*, int64_t>> queries = {
      {"CREATE TABLE affected_rows (value INTEGER)", 0},
      {"INSERT INTO affected_rows VALUES (1), (2), (3)", 3},
      {"CREATE TABLE affected_rows_other (value INTEGER)", 0},
      {"CREATE INDEX affected_rows_idx ON affected_rows(value)", 0},
      {"DROP TABLE affected_rows_other", 0},
      {"UPDATE affected_rows SET value = value + 10 WHERE value = 1", 1},
      {"UPDATE affected_rows SET value = value + 10 WHERE value = 99", 0},
      {"DELETE FROM affected_rows WHERE value = 2", 1},
      {"DELETE FROM affected_rows WHERE value = 99", 0},
      {"CREATE TABLE affected_rows_audit (value INTEGER)", 0},
      {"CREATE TRIGGER affected_rows_trigger AFTER INSERT ON affected_rows "
       "BEGIN INSERT INTO affected_rows_audit VALUES (new.value); END",
       0},
      {"INSERT INTO affected_rows VALUES (4), (5), (6)", 3},
      {"SELECT * FROM affected_rows_audit", 3},
      {"DELETE FROM affected_rows", 5},
      {"DROP INDEX affected_rows_idx", 0},
      {"DROP TABLE affected_rows", 0},
      {"DROP TABLE affected_rows_audit", 0},
  };
  for (const auto& [query, expected_rows] : queries) {
    SCOPED_TRACE(query);
    ASSERT_THAT(AdbcStatementSetSqlQuery(&statement, query, &error),
                adbc_validation::IsOkStatus(&error));
    int64_t rows_affected = -1;
    ASSERT_THAT(AdbcStatementExecuteQuery(&statement, nullptr, &rows_affected, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_EQ(expected_rows, rows_affected);
  }
}

TEST_F(SqliteStatementTest, RowsAffectedBoundParameters) {
  ASSERT_THAT(AdbcStatementNew(&connection, &statement, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcStatementSetSqlQuery(
                  &statement, "CREATE TABLE affected_rows_bound (value INTEGER)", &error),
              adbc_validation::IsOkStatus(&error));
  int64_t rows_affected = -1;
  ASSERT_THAT(AdbcStatementExecuteQuery(&statement, nullptr, &rows_affected, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_EQ(0, rows_affected);

  auto bind_values = [&](std::vector<std::optional<int64_t>> values) {
    adbc_validation::Handle<struct ArrowSchema> schema;
    adbc_validation::Handle<struct ArrowArray> array;
    struct ArrowError na_error = {};
    ASSERT_THAT(
        adbc_validation::MakeSchema(&schema.value, {{"value", NANOARROW_TYPE_INT64}}),
        adbc_validation::IsOkErrno());
    ASSERT_THAT(adbc_validation::MakeBatch<int64_t>(&schema.value, &array.value,
                                                    &na_error, values),
                adbc_validation::IsOkErrno(&na_error));
    ASSERT_THAT(AdbcStatementBind(&statement, &array.value, &schema.value, &error),
                adbc_validation::IsOkStatus(&error));
  };

  ASSERT_THAT(AdbcStatementSetSqlQuery(
                  &statement, "INSERT INTO affected_rows_bound VALUES (?)", &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcStatementPrepare(&statement, &error),
              adbc_validation::IsOkStatus(&error));
  for (int execution = 0; execution < 2; execution++) {
    ASSERT_NO_FATAL_FAILURE(bind_values({1, 2, 3}));
    ASSERT_THAT(AdbcStatementExecuteQuery(&statement, nullptr, &rows_affected, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_EQ(3, rows_affected);
  }

  ASSERT_THAT(
      AdbcStatementSetSqlQuery(
          &statement, "UPDATE affected_rows_bound SET value = value + 10 WHERE value = ?",
          &error),
      adbc_validation::IsOkStatus(&error));
  ASSERT_NO_FATAL_FAILURE(bind_values({1, 99, 3}));
  ASSERT_THAT(AdbcStatementExecuteQuery(&statement, nullptr, &rows_affected, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_EQ(4, rows_affected);

  ASSERT_THAT(AdbcStatementSetSqlQuery(
                  &statement, "DELETE FROM affected_rows_bound WHERE value = ?", &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_NO_FATAL_FAILURE(bind_values({11, 99, 13}));
  ASSERT_THAT(AdbcStatementExecuteQuery(&statement, nullptr, &rows_affected, &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_EQ(4, rows_affected);

  ASSERT_THAT(quirks()->DropTable(&connection, "affected_rows_bound", &error),
              adbc_validation::IsOkStatus(&error));
}

TEST_F(SqliteStatementTest, ConstraintError) {
  ASSERT_THAT(quirks()->DropTable(&connection, "constrainttable", &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcStatementNew(&connection, &statement, &error),
              adbc_validation::IsOkStatus(&error));

  for (const auto& stmt : {
           "CREATE TABLE constrainttable (id INTEGER PRIMARY KEY)",
           "INSERT INTO constrainttable (id) VALUES (1)",
       }) {
    ASSERT_THAT(AdbcStatementSetSqlQuery(&statement, stmt, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcStatementExecuteQuery(&statement, nullptr, nullptr, &error),
                adbc_validation::IsOkStatus(&error));
  }

  ASSERT_THAT(AdbcStatementSetSqlQuery(
                  &statement, "INSERT INTO constrainttable (id) VALUES (1)", &error),
              adbc_validation::IsOkStatus(&error));

  adbc_validation::StreamReader reader;
  ASSERT_THAT(AdbcStatementExecuteQuery(&statement, &reader.stream.value,
                                        &reader.rows_affected, &error),
              adbc_validation::IsStatus(ADBC_STATUS_INTEGRITY, &error));
  EXPECT_THAT(error.message,
              ::testing::HasSubstr("UNIQUE constraint failed: constrainttable.id"));
}

TEST_F(SqliteStatementTest, ConstraintErrorNoStream) {
  ASSERT_THAT(quirks()->DropTable(&connection, "constrainttable", &error),
              adbc_validation::IsOkStatus(&error));
  ASSERT_THAT(AdbcStatementNew(&connection, &statement, &error),
              adbc_validation::IsOkStatus(&error));

  for (const auto& stmt : {
           "CREATE TABLE constrainttable (id INTEGER PRIMARY KEY)",
           "INSERT INTO constrainttable (id) VALUES (1)",
       }) {
    ASSERT_THAT(AdbcStatementSetSqlQuery(&statement, stmt, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcStatementExecuteQuery(&statement, nullptr, nullptr, &error),
                adbc_validation::IsOkStatus(&error));
  }

  ASSERT_THAT(AdbcStatementSetSqlQuery(
                  &statement, "INSERT INTO constrainttable (id) VALUES (1)", &error),
              adbc_validation::IsOkStatus(&error));

  ASSERT_THAT(AdbcStatementExecuteQuery(&statement, nullptr, nullptr, &error),
              adbc_validation::IsStatus(ADBC_STATUS_INTEGRITY, &error));
  EXPECT_THAT(error.message,
              ::testing::HasSubstr("UNIQUE constraint failed: constrainttable.id"));
}

// A statement whose result stream is released before completion can fail when
// it is reset (https://www.sqlite.org/c3ref/reset.html); re-executing it must
// report that failure.
TEST(SqliteStatement, ReexecuteReportsDeferredFailure) {
  const std::string path =
      (std::filesystem::temp_directory_path() / "adbc_sqlite_deferred_failure.db")
          .string();
  std::error_code ec;
  std::filesystem::remove(path, ec);

  {
    // Hold a read transaction on another connection so that inserts can't commit
    sqlite3* other = nullptr;
    ASSERT_EQ(SQLITE_OK, sqlite3_open(path.c_str(), &other));
    std::unique_ptr<sqlite3, decltype(&sqlite3_close)> other_guard(other, &sqlite3_close);

    // Create the table, then keep a read transaction open: the ADBC insert below can't
    // commit while it's held
    ASSERT_EQ(SQLITE_OK, sqlite3_exec(other,
                                      "CREATE TABLE deferred (id INTEGER); BEGIN; "
                                      "SELECT * FROM deferred",
                                      nullptr, nullptr, nullptr));

    struct AdbcError error = ADBC_ERROR_INIT;
    adbc_validation::Handle<struct AdbcDatabase> database;
    adbc_validation::Handle<struct AdbcConnection> connection;
    adbc_validation::Handle<struct AdbcStatement> statement;
    constexpr const char* kBatchRows = "adbc.sqlite.query.batch_rows";

    ASSERT_THAT(AdbcDatabaseNew(&database.value, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcDatabaseSetOption(&database.value, "uri", path.c_str(), &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcDatabaseInit(&database.value, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcConnectionNew(&connection.value, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcConnectionInit(&connection.value, &database.value, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcStatementNew(&connection.value, &statement.value, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcStatementSetOptionInt(&statement.value, kBatchRows, 1, &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcStatementSetSqlQuery(
                    &statement.value, "INSERT INTO deferred VALUES (1), (2) RETURNING id",
                    &error),
                adbc_validation::IsOkStatus(&error));
    ASSERT_THAT(AdbcStatementPrepare(&statement.value, &error),
                adbc_validation::IsOkStatus(&error));

    {
      // Only the first row is read, so the statement does not run to completion
      adbc_validation::StreamReader reader;
      ASSERT_THAT(AdbcStatementExecuteQuery(&statement.value, &reader.stream.value,
                                            &reader.rows_affected, &error),
                  adbc_validation::IsOkStatus(&error));
    }

    adbc_validation::StreamReader reader;
    ASSERT_THAT(AdbcStatementExecuteQuery(&statement.value, &reader.stream.value,
                                          &reader.rows_affected, &error),
                adbc_validation::IsStatus(ADBC_STATUS_IO, &error));
    EXPECT_THAT(error.message, ::testing::HasSubstr("previous execution failed"));
    error.release(&error);
  }

  std::filesystem::remove(path, ec);
}

// -- SQLite Specific Tests ------------------------------------------

constexpr size_t kInferRows = 16;

using adbc_validation::CompareArray;
using adbc_validation::Handle;
using adbc_validation::IsOkErrno;
using adbc_validation::IsOkStatus;

/// Specific tests of the type-inferring reader
class SqliteReaderTest : public ::testing::Test {
 public:
  void SetUp() override {
    std::memset(&error, 0, sizeof(error));
    std::memset(&binder, 0, sizeof(binder));
    ASSERT_EQ(SQLITE_OK, sqlite3_open_v2(
                             ":memory:", &db,
                             SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI,
                             /*zVfs=*/nullptr));
  }
  void TearDown() override {
    if (error.release) error.release(&error);
    InternalAdbcSqliteBinderRelease(&binder);
    sqlite3_finalize(stmt);
    sqlite3_close(db);
  }

  void Exec(const std::string& query) {
    SCOPED_TRACE(query);
    int rc = sqlite3_prepare_v2(db, query.c_str(), static_cast<int>(query.size()), &stmt,
                                /*pzTail=*/nullptr);
    ASSERT_EQ(SQLITE_OK, rc) << "Failed to prepare query: " << sqlite3_errmsg(db);
    ASSERT_EQ(SQLITE_DONE, sqlite3_step(stmt));
    sqlite3_finalize(stmt);
    stmt = nullptr;
  }

  void Bind(struct ArrowArray* batch, struct ArrowSchema* schema,
            bool bind_by_name = false) {
    Handle<struct ArrowArrayStream> stream;
    struct ArrowArray batch_internal = *batch;
    batch->release = nullptr;
    adbc_validation::MakeStream(&stream.value, schema, {batch_internal});
    ASSERT_NO_FATAL_FAILURE(Bind(&stream.value, bind_by_name));
  }

  void Bind(struct ArrowArrayStream* stream, bool bind_by_name = false) {
    ASSERT_THAT(
        InternalAdbcSqliteBinderSetArrayStream(&binder, stream, bind_by_name, &error),
        IsOkStatus(&error));
  }

  void ExecSelect(const std::string& values, size_t infer_rows,
                  adbc_validation::StreamReader* reader) {
    ASSERT_NO_FATAL_FAILURE(Exec("CREATE TABLE foo (col)"));
    ASSERT_NO_FATAL_FAILURE(Exec("INSERT INTO foo VALUES " + values));
    const std::string query = "SELECT * FROM foo";
    ASSERT_NO_FATAL_FAILURE(Exec(query, infer_rows, reader));
    ASSERT_EQ(1, reader->schema->n_children);
  }

  void Exec(const std::string& query, size_t infer_rows,
            adbc_validation::StreamReader* reader) {
    ASSERT_EQ(SQLITE_OK,
              sqlite3_prepare_v2(db, query.c_str(), static_cast<int>(query.size()), &stmt,
                                 /*pzTail=*/nullptr));
    struct AdbcSqliteBinder* binder =
        this->binder.schema.release ? &this->binder : nullptr;
    ASSERT_THAT(InternalAdbcSqliteExportReader(db, stmt, binder, infer_rows,
                                               &reader->stream.value, &error),
                IsOkStatus(&error));
    ASSERT_NO_FATAL_FAILURE(reader->GetSchema());
  }

 protected:
  sqlite3* db = nullptr;
  sqlite3_stmt* stmt = nullptr;
  struct AdbcError error;
  struct AdbcSqliteBinder binder;
};

TEST_F(SqliteReaderTest, IntsNulls) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(ExecSelect("(NULL), (1), (NULL), (-1)", kInferRows, &reader));
  ASSERT_EQ(NANOARROW_TYPE_INT64, reader.fields[0].type);

  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(CompareArray<int64_t>(reader.array_view->children[0],
                                                {std::nullopt, 1, std::nullopt, -1}));
}

TEST_F(SqliteReaderTest, FloatsNulls) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(
      ExecSelect("(NULL), (1.0), (NULL), (-1.0), (0.0)", kInferRows, &reader));
  ASSERT_EQ(NANOARROW_TYPE_DOUBLE, reader.fields[0].type);

  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(CompareArray<double>(
      reader.array_view->children[0], {std::nullopt, 1.0, std::nullopt, -1.0, 0.0}));
}

TEST_F(SqliteReaderTest, IntsFloatsNulls) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(
      ExecSelect("(NULL), (1), (NULL), (-1.0), (0)", kInferRows, &reader));
  ASSERT_EQ(NANOARROW_TYPE_DOUBLE, reader.fields[0].type);

  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(CompareArray<double>(
      reader.array_view->children[0], {std::nullopt, 1.0, std::nullopt, -1.0, 0.0}));
}

TEST_F(SqliteReaderTest, IntsNullsStrsNullsInts) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(ExecSelect(
      R"((NULL), (1), (NULL), (-1), ('foo'), (NULL), (''), (24))", kInferRows, &reader));
  ASSERT_EQ(NANOARROW_TYPE_STRING, reader.fields[0].type);

  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(CompareArray<std::string>(
      reader.array_view->children[0],
      {std::nullopt, "1", std::nullopt, "-1", "foo", std::nullopt, "", "24"}));
}

TEST_F(SqliteReaderTest, IntExtremes) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(
      ExecSelect(R"((NULL), (9223372036854775807), (NULL), (-9223372036854775808))",
                 kInferRows, &reader));
  ASSERT_EQ(NANOARROW_TYPE_INT64, reader.fields[0].type);

  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<int64_t>(reader.array_view->children[0],
                            {std::nullopt, std::numeric_limits<int64_t>::max(),
                             std::nullopt, std::numeric_limits<int64_t>::min()}));
}

TEST_F(SqliteReaderTest, IntExtremesStrs) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(ExecSelect(
      R"((NULL), (9223372036854775807), (-9223372036854775808), (''), (9223372036854775807), (-9223372036854775808))",
      kInferRows, &reader));
  ASSERT_EQ(NANOARROW_TYPE_STRING, reader.fields[0].type);

  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(CompareArray<std::string>(reader.array_view->children[0],
                                                    {
                                                        std::nullopt,
                                                        "9223372036854775807",
                                                        "-9223372036854775808",
                                                        "",
                                                        "9223372036854775807",
                                                        "-9223372036854775808",
                                                    }));
}

TEST_F(SqliteReaderTest, FloatExtremes) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(
      ExecSelect(R"((NULL), (9e999), (NULL), (-9e999))", kInferRows, &reader));
  ASSERT_EQ(NANOARROW_TYPE_DOUBLE, reader.fields[0].type);

  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(CompareArray<double>(
      reader.array_view->children[0], {
                                          std::nullopt,
                                          std::numeric_limits<double>::infinity(),
                                          std::nullopt,
                                          -std::numeric_limits<double>::infinity(),
                                      }));
}

TEST_F(SqliteReaderTest, IntsFloatsStrs) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(
      ExecSelect(R"((1), (1.0), (''), (9e999), (-9e999))", kInferRows, &reader));
  ASSERT_EQ(NANOARROW_TYPE_STRING, reader.fields[0].type);

  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(CompareArray<std::string>(reader.array_view->children[0],
                                                    {"1.0", "1.0", "", "Inf", "-Inf"}));
}

TEST_F(SqliteReaderTest, InferFloatToStringPreservesPrecision) {
  ASSERT_NO_FATAL_FAILURE(Exec("CREATE TABLE foo (upcast_col, append_col)"));
  ASSERT_NO_FATAL_FAILURE(
      Exec("INSERT INTO foo VALUES "
           "(123456789.123, 'start'), "
           "(3.141592653589793, 123456789.123), "
           "(0.10000000000000002, 3.141592653589793), "
           "('end', 0.10000000000000002), "
           "(42, NULL), "
           "(NULL, 7), "
           "('original text', '')"));

  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(Exec("SELECT * FROM foo", kInferRows, &reader));
  ASSERT_EQ(NANOARROW_TYPE_STRING, reader.fields[0].type);
  ASSERT_EQ(NANOARROW_TYPE_STRING, reader.fields[1].type);
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(CompareArray<std::string>(
      reader.array_view->children[0],
      {"123456789.123", "3.1415926535897931", "0.10000000000000002", "end", "42",
       std::nullopt, "original text"}));
  ASSERT_NO_FATAL_FAILURE(CompareArray<std::string>(
      reader.array_view->children[1], {"start", "123456789.123", "3.1415926535897931",
                                       "0.10000000000000002", std::nullopt, "7", ""}));
}

TEST_F(SqliteReaderTest, InferFloatToStringUsesDotDecimalInCommaLocale) {
  ASSERT_NO_FATAL_FAILURE(Exec("CREATE TABLE foo (col)"));
  ASSERT_NO_FATAL_FAILURE(Exec("INSERT INTO foo VALUES (1.5), ('text')"));
  ASSERT_EQ(SQLITE_OK,
            sqlite3_prepare_v2(db, "SELECT * FROM foo", -1, &stmt, /*pzTail=*/nullptr));

  const char* current_locale = std::setlocale(LC_NUMERIC, nullptr);
  ASSERT_NE(nullptr, current_locale);
  const std::string original_locale(current_locale);

  struct RestoreLocale {
    std::string name;
    ~RestoreLocale() { std::setlocale(LC_NUMERIC, name.c_str()); }
  } restore{original_locale};

  const char* comma_locales[] = {"de_DE.UTF-8", "de_DE.utf8", "de_DE",
                                 "German_Germany.1252"};
  bool comma_locale_available = false;
  for (const char* locale : comma_locales) {
    if (std::setlocale(LC_NUMERIC, locale) != nullptr &&
        std::strcmp(std::localeconv()->decimal_point, ",") == 0) {
      comma_locale_available = true;
      break;
    }
  }
  if (!comma_locale_available) {
    GTEST_SKIP() << "No decimal-comma locale is installed";
  }

  adbc_validation::StreamReader reader;
  ASSERT_THAT(InternalAdbcSqliteExportReader(db, stmt, /*binder=*/nullptr, kInferRows,
                                             &reader.stream.value, &error),
              IsOkStatus(&error));
  ASSERT_NO_FATAL_FAILURE(reader.GetSchema());
  ASSERT_EQ(NANOARROW_TYPE_STRING, reader.fields[0].type);
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  const ArrowStringView actual =
      ArrowArrayViewGetStringUnsafe(reader.array_view->children[0], 0);
  EXPECT_EQ(std::string_view(actual.data, actual.size_bytes), "1.5");
}

TEST_F(SqliteReaderTest, InferFloatToStringIsConsistentAcrossBatchSizes) {
  const std::string query =
      "SELECT column1 FROM (VALUES ('start'), (3.141592653589793), "
      "(0.10000000000000002))";
  auto read_all = [&](size_t infer_rows, std::vector<std::string>& values) {
    adbc_validation::StreamReader reader;
    ASSERT_NO_FATAL_FAILURE(Exec(query, infer_rows, &reader));
    ASSERT_EQ(NANOARROW_TYPE_STRING, reader.fields[0].type);

    while (true) {
      ASSERT_EQ(0, reader.MaybeNext());
      if (!reader.array->release) break;
      ArrowArrayView* column = reader.array_view->children[0];
      for (int64_t i = 0; i < column->length; i++) {
        ASSERT_FALSE(ArrowArrayViewIsNull(column, i));
        const ArrowStringView value = ArrowArrayViewGetStringUnsafe(column, i);
        values.emplace_back(value.data, value.size_bytes);
      }
    }
  };

  std::vector<std::string> single_row_batches;
  read_all(/*infer_rows=*/1, single_row_batches);
  ASSERT_EQ(SQLITE_OK, sqlite3_finalize(stmt));
  stmt = nullptr;

  std::vector<std::string> one_inference_batch;
  read_all(/*infer_rows=*/3, one_inference_batch);
  ASSERT_EQ(SQLITE_OK, sqlite3_finalize(stmt));
  stmt = nullptr;

  ASSERT_EQ(3U, single_row_batches.size());
  EXPECT_EQ(single_row_batches, one_inference_batch);
}

TEST_F(SqliteReaderTest, InferIntReadInt) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(
      ExecSelect(R"((1), (NULL), (2), (NULL))", /*infer_rows=*/2, &reader));
  ASSERT_EQ(NANOARROW_TYPE_INT64, reader.fields[0].type);
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<int64_t>(reader.array_view->children[0], {1, std::nullopt}));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<int64_t>(reader.array_view->children[0], {2, std::nullopt}));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_EQ(nullptr, reader.array->release);
}

TEST_F(SqliteReaderTest, InferIntRejectFloat) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(
      ExecSelect(R"((1), (NULL), (2E0), (NULL))", /*infer_rows=*/2, &reader));
  ASSERT_EQ(NANOARROW_TYPE_INT64, reader.fields[0].type);
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<int64_t>(reader.array_view->children[0], {1, std::nullopt}));

  ASSERT_THAT(reader.MaybeNext(), ::testing::Not(IsOkErrno()));
  ASSERT_THAT(reader.stream->get_last_error(&reader.stream.value),
              ::testing::HasSubstr(
                  "[SQLite] Type mismatch in column 0: expected INT64 but got DOUBLE"));
}

TEST_F(SqliteReaderTest, InferIntRejectStr) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(
      ExecSelect(R"((1), (NULL), (''), (NULL))", /*infer_rows=*/2, &reader));
  ASSERT_EQ(NANOARROW_TYPE_INT64, reader.fields[0].type);
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<int64_t>(reader.array_view->children[0], {1, std::nullopt}));

  ASSERT_THAT(reader.MaybeNext(), ::testing::Not(IsOkErrno()));
  ASSERT_THAT(
      reader.stream->get_last_error(&reader.stream.value),
      ::testing::HasSubstr(
          "[SQLite] Type mismatch in column 0: expected INT64 but got STRING/BINARY"));
}

TEST_F(SqliteReaderTest, InferIntRejectBlob) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(
      ExecSelect(R"((1), (NULL), (X''), (NULL))", /*infer_rows=*/2, &reader));
  ASSERT_EQ(NANOARROW_TYPE_INT64, reader.fields[0].type);
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<int64_t>(reader.array_view->children[0], {1, std::nullopt}));

  ASSERT_THAT(reader.MaybeNext(), ::testing::Not(IsOkErrno()));
  ASSERT_THAT(
      reader.stream->get_last_error(&reader.stream.value),
      ::testing::HasSubstr(
          "[SQLite] Type mismatch in column 0: expected INT64 but got STRING/BINARY"));
}

TEST_F(SqliteReaderTest, InferFloatReadIntFloat) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(
      ExecSelect(R"((1E0), (NULL), (2E0), (3), (NULL))", /*infer_rows=*/2, &reader));
  ASSERT_EQ(NANOARROW_TYPE_DOUBLE, reader.fields[0].type);
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<double>(reader.array_view->children[0], {1.0, std::nullopt}));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<double>(reader.array_view->children[0], {2.0, 3.0}));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<double>(reader.array_view->children[0], {std::nullopt}));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_EQ(nullptr, reader.array->release);
}

TEST_F(SqliteReaderTest, InferFloatRejectStr) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(ExecSelect(R"((1E0), (NULL), (2E0), (3), (''), (NULL))",
                                     /*infer_rows=*/2, &reader));
  ASSERT_EQ(NANOARROW_TYPE_DOUBLE, reader.fields[0].type);
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<double>(reader.array_view->children[0], {1.0, std::nullopt}));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<double>(reader.array_view->children[0], {2.0, 3.0}));

  ASSERT_THAT(reader.MaybeNext(), ::testing::Not(IsOkErrno()));
  ASSERT_THAT(
      reader.stream->get_last_error(&reader.stream.value),
      ::testing::HasSubstr(
          "[SQLite] Type mismatch in column 0: expected DOUBLE but got STRING/BINARY"));
}

TEST_F(SqliteReaderTest, InferFloatRejectBlob) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(ExecSelect(R"((1E0), (NULL), (2E0), (3), (X''), (NULL))",
                                     /*infer_rows=*/2, &reader));
  ASSERT_EQ(NANOARROW_TYPE_DOUBLE, reader.fields[0].type);
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<double>(reader.array_view->children[0], {1.0, std::nullopt}));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<double>(reader.array_view->children[0], {2.0, 3.0}));

  ASSERT_THAT(reader.MaybeNext(), ::testing::Not(IsOkErrno()));
  ASSERT_THAT(
      reader.stream->get_last_error(&reader.stream.value),
      ::testing::HasSubstr(
          "[SQLite] Type mismatch in column 0: expected DOUBLE but got STRING/BINARY"));
}

TEST_F(SqliteReaderTest, InferStrReadAll) {
  adbc_validation::StreamReader reader;
  ASSERT_NO_FATAL_FAILURE(ExecSelect(R"((''), (NULL), (2), (3E0), ('foo'), (NULL))",
                                     /*infer_rows=*/2, &reader));
  ASSERT_EQ(NANOARROW_TYPE_STRING, reader.fields[0].type);
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<std::string>(reader.array_view->children[0], {"", std::nullopt}));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<std::string>(reader.array_view->children[0], {"2", "3.0"}));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<std::string>(reader.array_view->children[0], {"foo", std::nullopt}));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_EQ(nullptr, reader.array->release);
}

TEST_F(SqliteReaderTest, InferOneParam) {
  adbc_validation::StreamReader reader;
  Handle<struct ArrowSchema> schema;
  Handle<struct ArrowArray> batch;

  ASSERT_THAT(adbc_validation::MakeSchema(&schema.value, {{"", NANOARROW_TYPE_INT64}}),
              IsOkErrno());
  ASSERT_THAT(
      adbc_validation::MakeBatch<int64_t>(&schema.value, &batch.value, /*error=*/nullptr,
                                          {std::nullopt, 2, 4, -1}),
      IsOkErrno());

  ASSERT_NO_FATAL_FAILURE(Bind(&batch.value, &schema.value));
  ASSERT_NO_FATAL_FAILURE(Exec("SELECT ?", /*infer_rows=*/2, &reader));

  ASSERT_EQ(1, reader.schema->n_children);
  ASSERT_EQ(NANOARROW_TYPE_INT64, reader.fields[0].type);
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<int64_t>(reader.array_view->children[0], {std::nullopt, 2}));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(CompareArray<int64_t>(reader.array_view->children[0], {4, -1}));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_EQ(nullptr, reader.array->release);
}

TEST_F(SqliteReaderTest, InferOneParamStream) {
  adbc_validation::StreamReader reader;
  Handle<struct ArrowArrayStream> stream;
  Handle<struct ArrowSchema> schema;
  std::vector<struct ArrowArray> batches(3);

  ASSERT_THAT(adbc_validation::MakeSchema(&schema.value, {{"", NANOARROW_TYPE_INT64}}),
              IsOkErrno());
  ASSERT_THAT(adbc_validation::MakeBatch<int64_t>(&schema.value, &batches[0],
                                                  /*error=*/nullptr, {std::nullopt, 1}),
              IsOkErrno());
  ASSERT_THAT(adbc_validation::MakeBatch<int64_t>(&schema.value, &batches[1],
                                                  /*error=*/nullptr, {2, 3}),
              IsOkErrno());
  ASSERT_THAT(adbc_validation::MakeBatch<int64_t>(&schema.value, &batches[2],
                                                  /*error=*/nullptr, {4, std::nullopt}),
              IsOkErrno());
  adbc_validation::MakeStream(&stream.value, &schema.value, std::move(batches));

  ASSERT_NO_FATAL_FAILURE(Bind(&stream.value));
  ASSERT_NO_FATAL_FAILURE(Exec("SELECT ?", /*infer_rows=*/3, &reader));

  ASSERT_EQ(1, reader.schema->n_children);
  ASSERT_EQ(NANOARROW_TYPE_INT64, reader.fields[0].type);
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<int64_t>(reader.array_view->children[0], {std::nullopt, 1, 2}));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<int64_t>(reader.array_view->children[0], {3, 4, std::nullopt}));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_EQ(nullptr, reader.array->release);
}

TEST_F(SqliteReaderTest, InferTypedParams) {
  adbc_validation::StreamReader reader;
  Handle<struct ArrowSchema> schema;
  Handle<struct ArrowArray> batch;

  ASSERT_NO_FATAL_FAILURE(Exec("CREATE TABLE foo (idx, value)"));
  ASSERT_NO_FATAL_FAILURE(
      Exec(R"(INSERT INTO foo VALUES (0, 'foo'), (1, NULL), (2, 4), (3, 1E2))"));

  ASSERT_THAT(adbc_validation::MakeSchema(&schema.value, {{"", NANOARROW_TYPE_INT64}}),
              IsOkErrno());
  ASSERT_THAT(adbc_validation::MakeBatch<int64_t>(&schema.value, &batch.value,
                                                  /*error=*/nullptr, {1, 2, 3, 0}),
              IsOkErrno());

  ASSERT_NO_FATAL_FAILURE(Bind(&batch.value, &schema.value));
  ASSERT_NO_FATAL_FAILURE(
      Exec("SELECT value FROM foo WHERE idx = ?", /*infer_rows=*/2, &reader));
  ASSERT_EQ(1, reader.schema->n_children);
  ASSERT_EQ(NANOARROW_TYPE_INT64, reader.fields[0].type);

  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<int64_t>(reader.array_view->children[0], {std::nullopt, 4}));
  ASSERT_THAT(reader.MaybeNext(), ::testing::Not(IsOkErrno()));
  ASSERT_THAT(reader.stream->get_last_error(&reader.stream.value),
              ::testing::HasSubstr(
                  "[SQLite] Type mismatch in column 0: expected INT64 but got DOUBLE"));
}

TEST_F(SqliteReaderTest, BindByName) {
  adbc_validation::StreamReader reader;
  Handle<struct ArrowSchema> schema;
  Handle<struct ArrowArray> batch;

  ASSERT_THAT(adbc_validation::MakeSchema(&schema.value,
                                          {
                                              {"@b", NANOARROW_TYPE_INT64},
                                              {"@a", NANOARROW_TYPE_INT64},
                                          }),
              IsOkErrno());
  ASSERT_THAT((adbc_validation::MakeBatch<int64_t, int64_t>(&schema.value, &batch.value,
                                                            /*error=*/nullptr, {1}, {2})),
              IsOkErrno());

  ASSERT_NO_FATAL_FAILURE(Bind(&batch.value, &schema.value, true));
  ASSERT_NO_FATAL_FAILURE(Exec("SELECT @a, @b", /*infer_rows=*/2, &reader));
  ASSERT_EQ(2, reader.schema->n_children);
  ASSERT_EQ(NANOARROW_TYPE_INT64, reader.fields[0].type);
  ASSERT_EQ(NANOARROW_TYPE_INT64, reader.fields[1].type);

  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(CompareArray<int64_t>(reader.array_view->children[0], {2}));
  ASSERT_NO_FATAL_FAILURE(CompareArray<int64_t>(reader.array_view->children[1], {1}));
}

class SqliteUnprefixedNameTest : public SqliteReaderTest,
                                 public ::testing::WithParamInterface<const char*> {};

TEST_P(SqliteUnprefixedNameTest, BindByNameWithoutPrefix) {
  adbc_validation::StreamReader reader;
  Handle<struct ArrowSchema> schema;
  Handle<struct ArrowArray> batch;
  ASSERT_THAT(adbc_validation::MakeSchema(&schema.value, {{"b", NANOARROW_TYPE_INT64},
                                                          {"a", NANOARROW_TYPE_INT64}}),
              IsOkErrno());
  ASSERT_THAT((adbc_validation::MakeBatch<int64_t, int64_t>(&schema.value, &batch.value,
                                                            nullptr, {1, 3}, {2, 4})),
              IsOkErrno());
  ASSERT_NO_FATAL_FAILURE(Bind(&batch.value, &schema.value, true));
  ASSERT_NO_FATAL_FAILURE(Exec(GetParam(), 2, &reader));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(CompareArray<int64_t>(reader.array_view->children[0], {2, 4}));
  ASSERT_NO_FATAL_FAILURE(CompareArray<int64_t>(reader.array_view->children[1], {1, 3}));
}

INSTANTIATE_TEST_SUITE_P(Prefixes, SqliteUnprefixedNameTest,
                         ::testing::Values("SELECT :a, :b", "SELECT @a, @b",
                                           "SELECT $a, $b", "SELECT :a, @b"));

TEST_F(SqliteReaderTest, BindByNameRejectsAmbiguousUnprefixedName) {
  Handle<struct ArrowSchema> schema;
  Handle<struct ArrowArray> batch;
  ASSERT_THAT(adbc_validation::MakeSchema(&schema.value, {{"a", NANOARROW_TYPE_INT64}}),
              IsOkErrno());
  ASSERT_THAT(
      adbc_validation::MakeBatch<int64_t>(&schema.value, &batch.value, nullptr, {42}),
      IsOkErrno());
  ASSERT_NO_FATAL_FAILURE(Bind(&batch.value, &schema.value, true));
  ASSERT_EQ(SQLITE_OK, sqlite3_prepare_v2(db, "SELECT :a, @a", -1, &stmt, nullptr));
  char finished = 0;
  ASSERT_EQ(ADBC_STATUS_INVALID_ARGUMENT,
            InternalAdbcSqliteBinderBindNext(&binder, db, stmt, &finished, &error));
  ASSERT_THAT(error.message, ::testing::HasSubstr("ambiguous parameter `a`"));
  ASSERT_EQ(ADBC_STATUS_INVALID_ARGUMENT,
            InternalAdbcSqliteBinderBindNext(&binder, db, stmt, &finished, &error));
}

class SqliteUnnamedFieldTest : public SqliteReaderTest,
                               public ::testing::WithParamInterface<int> {};

TEST_P(SqliteUnnamedFieldTest, BindByNameRejectsUnnamedField) {
  Handle<struct ArrowSchema> schema;
  Handle<struct ArrowArray> batch;
  ASSERT_THAT(adbc_validation::MakeSchema(&schema.value, {{"a", NANOARROW_TYPE_INT64},
                                                          {"b", NANOARROW_TYPE_INT64}}),
              IsOkErrno());
  ASSERT_THAT(ArrowSchemaSetName(schema->children[GetParam()], nullptr), IsOkErrno());
  ASSERT_THAT((adbc_validation::MakeBatch<int64_t, int64_t>(&schema.value, &batch.value,
                                                            nullptr, {1}, {2})),
              IsOkErrno());
  ASSERT_NO_FATAL_FAILURE(Bind(&batch.value, &schema.value, true));
  ASSERT_EQ(nullptr, binder.schema.children[GetParam()]->name);
  ASSERT_EQ(SQLITE_OK, sqlite3_prepare_v2(db, "SELECT :a, @b", -1, &stmt, nullptr));
  char finished = 0;
  for (int attempt = 0; attempt < 2; attempt++) {
    ASSERT_EQ(ADBC_STATUS_INVALID_ARGUMENT,
              InternalAdbcSqliteBinderBindNext(&binder, db, stmt, &finished, &error));
    ASSERT_THAT(error.message, ::testing::HasSubstr("has no name"));
    ASSERT_EQ(0, binder.param_indices[0]);
  }
}

INSTANTIATE_TEST_SUITE_P(FieldPositions, SqliteUnnamedFieldTest, ::testing::Values(0, 1));

TEST_F(SqliteReaderTest, BindByNameKeepsExactPrefixPrecedence) {
  adbc_validation::StreamReader reader;
  Handle<struct ArrowSchema> schema;
  Handle<struct ArrowArray> batch;
  ASSERT_THAT(adbc_validation::MakeSchema(&schema.value, {{"@a", NANOARROW_TYPE_INT64},
                                                          {":a", NANOARROW_TYPE_INT64}}),
              IsOkErrno());
  ASSERT_THAT((adbc_validation::MakeBatch<int64_t, int64_t>(&schema.value, &batch.value,
                                                            nullptr, {1}, {2})),
              IsOkErrno());
  ASSERT_NO_FATAL_FAILURE(Bind(&batch.value, &schema.value, true));
  ASSERT_NO_FATAL_FAILURE(Exec("SELECT :a, @a", 2, &reader));
  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(CompareArray<int64_t>(reader.array_view->children[0], {2}));
  ASSERT_NO_FATAL_FAILURE(CompareArray<int64_t>(reader.array_view->children[1], {1}));
}

TEST_F(SqliteReaderTest, BindByNameRejectsDuplicateResolvedIndex) {
  Handle<struct ArrowSchema> schema;
  Handle<struct ArrowArray> batch;
  ASSERT_THAT(adbc_validation::MakeSchema(&schema.value, {{"a", NANOARROW_TYPE_INT64},
                                                          {":a", NANOARROW_TYPE_INT64}}),
              IsOkErrno());
  ASSERT_THAT((adbc_validation::MakeBatch<int64_t, int64_t>(&schema.value, &batch.value,
                                                            nullptr, {1}, {2})),
              IsOkErrno());
  ASSERT_NO_FATAL_FAILURE(Bind(&batch.value, &schema.value, true));
  ASSERT_EQ(SQLITE_OK, sqlite3_prepare_v2(db, "SELECT :a, @b", -1, &stmt, nullptr));
  char finished = 0;
  ASSERT_EQ(ADBC_STATUS_INVALID_ARGUMENT,
            InternalAdbcSqliteBinderBindNext(&binder, db, stmt, &finished, &error));
  ASSERT_THAT(error.message,
              ::testing::HasSubstr("both resolve to SQLite parameter `:a`"));
}

TEST_F(SqliteReaderTest, MultiValueParams) {
  // Regression test for apache/arrow-adbc#734
  adbc_validation::StreamReader reader;
  Handle<struct ArrowSchema> schema;
  Handle<struct ArrowArray> batch;

  ASSERT_NO_FATAL_FAILURE(Exec("CREATE TABLE foo (col)"));
  ASSERT_NO_FATAL_FAILURE(
      Exec("INSERT INTO foo VALUES (1), (2), (2), (3), (3), (3), (4), (4), (4), (4)"));

  ASSERT_THAT(adbc_validation::MakeSchema(&schema.value, {{"", NANOARROW_TYPE_INT64}}),
              IsOkErrno());
  ASSERT_THAT(adbc_validation::MakeBatch<int64_t>(&schema.value, &batch.value,
                                                  /*error=*/nullptr, {4, 1, 3, 2}),
              IsOkErrno());

  ASSERT_NO_FATAL_FAILURE(Bind(&batch.value, &schema.value));
  ASSERT_NO_FATAL_FAILURE(
      Exec("SELECT col FROM foo WHERE col = ?", /*infer_rows=*/3, &reader));
  ASSERT_EQ(1, reader.schema->n_children);
  ASSERT_EQ(NANOARROW_TYPE_INT64, reader.fields[0].type);

  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<int64_t>(reader.array_view->children[0], {4, 4, 4}));

  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<int64_t>(reader.array_view->children[0], {4, 1, 3}));

  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(
      CompareArray<int64_t>(reader.array_view->children[0], {3, 3, 2}));

  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_NO_FATAL_FAILURE(CompareArray<int64_t>(reader.array_view->children[0], {2}));

  ASSERT_NO_FATAL_FAILURE(reader.Next());
  ASSERT_EQ(nullptr, reader.array->release);
}

template <typename CType>
class SqliteNumericParamTest : public SqliteReaderTest,
                               public ::testing::WithParamInterface<ArrowType> {
 public:
  void Test(ArrowType expected_type) {
    adbc_validation::StreamReader reader;
    Handle<struct ArrowSchema> schema;
    Handle<struct ArrowArray> batch;

    ASSERT_THAT(adbc_validation::MakeSchema(&schema.value, {{"", GetParam()}}),
                IsOkErrno());
    ASSERT_THAT(adbc_validation::MakeBatch<CType>(&schema.value, &batch.value,
                                                  /*error=*/nullptr,
                                                  {std::nullopt, 0, 1, 2, 4, 8}),
                IsOkErrno());

    ASSERT_NO_FATAL_FAILURE(Bind(&batch.value, &schema.value));
    ASSERT_NO_FATAL_FAILURE(Exec("SELECT ?", /*infer_rows=*/2, &reader));

    ASSERT_EQ(1, reader.schema->n_children);
    ASSERT_EQ(expected_type, reader.fields[0].type);
    ASSERT_NO_FATAL_FAILURE(reader.Next());
    ASSERT_NO_FATAL_FAILURE(
        CompareArray<CType>(reader.array_view->children[0], {std::nullopt, 0}));
    ASSERT_NO_FATAL_FAILURE(reader.Next());
    ASSERT_NO_FATAL_FAILURE(CompareArray<CType>(reader.array_view->children[0], {1, 2}));
    ASSERT_NO_FATAL_FAILURE(reader.Next());
    ASSERT_NO_FATAL_FAILURE(CompareArray<CType>(reader.array_view->children[0], {4, 8}));
    ASSERT_NO_FATAL_FAILURE(reader.Next());
    ASSERT_EQ(nullptr, reader.array->release);
  }
};

class SqliteIntParamTest : public SqliteNumericParamTest<int64_t> {};

TEST_P(SqliteIntParamTest, BindInt) {
  ASSERT_NO_FATAL_FAILURE(Test(NANOARROW_TYPE_INT64));
}

INSTANTIATE_TEST_SUITE_P(IntTypes, SqliteIntParamTest,
                         ::testing::Values(NANOARROW_TYPE_UINT8, NANOARROW_TYPE_UINT16,
                                           NANOARROW_TYPE_UINT32, NANOARROW_TYPE_UINT64,
                                           NANOARROW_TYPE_INT8, NANOARROW_TYPE_INT16,
                                           NANOARROW_TYPE_INT32, NANOARROW_TYPE_INT64));

class SqliteFloatParamTest : public SqliteNumericParamTest<double> {};

TEST_P(SqliteFloatParamTest, BindFloat) {
  ASSERT_NO_FATAL_FAILURE(Test(NANOARROW_TYPE_DOUBLE));
}

INSTANTIATE_TEST_SUITE_P(FloatTypes, SqliteFloatParamTest,
                         ::testing::Values(
                             // XXX: AppendDouble currently doesn't really work with
                             // floats (FLT_MIN/FLT_MAX isn't the right thing)

                             // NANOARROW_TYPE_FLOAT,
                             NANOARROW_TYPE_DOUBLE));

TEST(SqliteUriErrors, InvalidInputDoesNotLeak) {
  for (const char* uri :
       {"file:test?mode=sentinel_secret", "sqlite://test?cache=sentinel_secret",
        "file:test?vfs=sentinel_secret"}) {
    struct AdbcError error = {};
    adbc_validation::Handle<struct AdbcDatabase> database;
    ASSERT_EQ(ADBC_STATUS_OK, AdbcDatabaseNew(&database.value, &error));
    ASSERT_EQ(ADBC_STATUS_OK, AdbcDatabaseSetOption(&database.value, "uri", uri, &error));
    ASSERT_EQ(ADBC_STATUS_INVALID_ARGUMENT, AdbcDatabaseInit(&database.value, &error));
    ASSERT_NE(nullptr, error.message);
    EXPECT_THAT(error.message, ::testing::Not(::testing::HasSubstr("sentinel")));
    if (error.release) error.release(&error);
  }
}

TEST(SqliteUriErrors, OpenFailureDoesNotLeak) {
  struct AdbcError error = {};
  adbc_validation::Handle<struct AdbcDatabase> database;
  const auto path = std::filesystem::temp_directory_path() /
                    "adbc-sentinel-nonexistent-parent" / "database.db";
  ASSERT_FALSE(std::filesystem::exists(path.parent_path()));
  const std::string uri = "file:" + path.string() + "?mode=ro";
  ASSERT_EQ(ADBC_STATUS_OK, AdbcDatabaseNew(&database.value, &error));
  ASSERT_EQ(ADBC_STATUS_OK,
            AdbcDatabaseSetOption(&database.value, "uri", uri.c_str(), &error));
  ASSERT_EQ(ADBC_STATUS_IO, AdbcDatabaseInit(&database.value, &error));
  ASSERT_NE(nullptr, error.message);
  EXPECT_THAT(error.message, ::testing::Not(::testing::HasSubstr("sentinel")));
  EXPECT_THAT(error.message, ::testing::HasSubstr("failed to open database"));
  if (error.release) error.release(&error);
}
