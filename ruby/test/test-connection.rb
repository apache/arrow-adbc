# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

class ConnectionTest < Test::Unit::TestCase
  def setup
    options = {
      driver: "adbc_driver_sqlite",
      uri: ":memory:",
    }
    ADBC::Database.open(**options) do |database|
      connect_options = {}
      database.connect(**connect_options) do |connection|
        @connection = connection
        yield
      end
    end
  end

  sub_test_case("#query") do
    def test_block
      @connection.query("SELECT 1") do |reader, n_rows_affected|
        assert_equal([
                       Arrow::Table.new("1" => Arrow::Int64Array.new([1])),
                       -1,
                     ],
                     [
                       reader.read_all,
                       n_rows_affected,
                     ])
      end
    end

    def test_no_block
      assert_equal([
                     Arrow::Table.new("1" => Arrow::Int64Array.new([1])),
                     -1,
                   ],
                   @connection.query("SELECT 1"))
    end
  end

  sub_test_case("#ingest") do
    def test_record_batch
      numbers = Arrow::Int64Array.new([10, 20, 30])
      record_batch = Arrow::RecordBatch.new(number: numbers)
      @connection.ingest("data", record_batch)
      table, n_rows_affected = @connection.query("SELECT * FROM data")
      assert_equal([
                     Arrow::Table.new(number: numbers),
                     -1,
                   ],
                   [
                     table,
                     n_rows_affected,
                   ])
    end

    def test_record_batch_reader
      numbers = Arrow::Int64Array.new([10, 20, 30])
      record_batch = Arrow::RecordBatch.new(number: numbers)
      @connection.ingest("data", Arrow::RecordBatchReader.new([record_batch]))
      table, n_rows_affected = @connection.query("SELECT * FROM data")
      assert_equal([
                     Arrow::Table.new(number: numbers),
                     -1,
                   ],
                   [
                     table,
                     n_rows_affected,
                   ])
    end

    def test_arrow_table
      numbers = Arrow::Int64Array.new([10, 20, 30])
      input_table = Arrow::Table.new(number: numbers)
      @connection.ingest("data", input_table)
      table, n_rows_affected = @connection.query("SELECT * FROM data")
      assert_equal([
                     input_table,
                     -1,
                   ],
                   [
                     table,
                     n_rows_affected,
                   ])
    end

    def test_mode_replace
      numbers = Arrow::Int64Array.new([10, 20, 30])
      names = Arrow::StringArray.new(["a", "b"])
      old_table = Arrow::Table.new(number: numbers)
      new_table = Arrow::Table.new(name: names)
      @connection.ingest("data", old_table)
      old_result, = @connection.query("SELECT * FROM data")
      @connection.ingest("data", new_table, mode: :replace)
      new_result, = @connection.query("SELECT * FROM data")
      assert_equal([
                     old_table,
                     new_table,
                   ],
                   [
                     old_result,
                     new_result,
                   ])
    end

    def test_mode_create_append
      numbers1 = Arrow::Int64Array.new([10, 20, 30])
      numbers2 = Arrow::Int64Array.new([40, 50])
      table1 = Arrow::Table.new(number: numbers1)
      table2 = Arrow::Table.new(number: numbers2)
      @connection.ingest("data", table1, mode: :create_append)
      created_result, = @connection.query("SELECT * FROM data")
      @connection.ingest("data", table2, mode: :create_append)
      appended_result, = @connection.query("SELECT * FROM data")
      assert_equal([
                     table1,
                     table1.concatenate([table2]),
                   ],
                   [
                     created_result,
                     appended_result,
                   ])
    end

    def test_temporary
      numbers = Arrow::Int64Array.new([10, 20, 30])
      input_table = Arrow::Table.new(number: numbers)
      temporary_tables_sql = "SELECT name FROM sqlite_temp_master"
      main_tables_sql = "SELECT name FROM main.sqlite_master"
      old_temporary_tables, = @connection.query(temporary_tables_sql)
      @connection.ingest("data", input_table, temporary: true)
      new_temporary_tables, = @connection.query(temporary_tables_sql)
      main_tables, = @connection.query(main_tables_sql)
      assert_equal([
                     [],
                     [["data"]],
                     [],
                   ],
                   [
                     old_temporary_tables.raw_records,
                     new_temporary_tables.raw_records,
                     main_tables.raw_records,
                   ])
    end

    def test_catalog
      numbers = Arrow::Int64Array.new([10, 20, 30])
      input_table = Arrow::Table.new(number: numbers)
      @connection.query("ATTACH DATABASE ':memory:' AS other")
      other_tables_sql = "SELECT name FROM other.sqlite_master"
      main_tables_sql = "SELECT name FROM main.sqlite_master"
      old_other_tables, = @connection.query(other_tables_sql)
      @connection.ingest("data", input_table, catalog: "other")
      new_other_tables, = @connection.query(other_tables_sql)
      main_tables, = @connection.query(main_tables_sql)
      assert_equal([
                     [],
                     [["data"]],
                     [],
                   ],
                   [
                     old_other_tables.raw_records,
                     new_other_tables.raw_records,
                     main_tables.raw_records,
                   ])
    end

    def test_db_schema
      numbers = Arrow::Int64Array.new([10, 20, 30])
      input_table = Arrow::Table.new(number: numbers)
      assert_raise(ADBC::Error::NotImplemented) do
        @connection.ingest("data", input_table, db_schema: "other")
      end
    end
  end

  sub_test_case("#info") do
    def test_all
      info = @connection.info
      [
        :vendor_version,
        :driver_version,
        :driver_arrow_version,
      ].each do |version_name|
        next unless info.key?(version_name)
        info[version_name] = normalize_version(info[version_name])
      end
      assert_equal({
                     vendor_name: "SQLite",
                     vendor_version: "X.Y.Z",
                     driver_name: "ADBC SQLite Driver",
                     driver_version: "X.Y.Z",
                     driver_arrow_version: "X.Y.Z",
                     driver_adbc_version: ADBC::VERSION_1_1_0,
                   },
                   info)
    end

    def test_integer
      assert_equal({vendor_name: "SQLite"},
                   @connection.info([ADBC::Info::VENDOR_NAME]))
    end

    def test_symbol
      assert_equal({vendor_name: "SQLite"},
                   @connection.info([:vendor_name]))
    end

    def test_STRING
      assert_equal({vendor_name: "SQLite"},
                   @connection.info(["VENDOR_NAME"]))
    end

    def test_unknown_request
      # 529 is SQL_SCHEMA_TERM, which ADBC::Info doesn't have and the
      # SQLite driver doesn't return.
      assert_equal({vendor_name: "SQLite"},
                   @connection.info([ADBC::Info::VENDOR_NAME, 529]))
    end

    def test_unknown_result
      # Pretend the driver returned 529 (SQL_SCHEMA_TERM), which
      # ADBC::Info doesn't have.
      def @connection.get_info(codes)
        super([ADBC::Info::VENDOR_NAME]) do |table|
          info_name = Arrow::UInt32Array.new([529])
          yield(Arrow::Table.new(table.schema,
                                 [info_name, table[:info_value].data]))
        end
      end
      assert_equal({529 => "SQLite"},
                   @connection.info)
    end
  end

  def test_get_option
    assert_equal("main",
                 @connection.get_option("adbc.connection.catalog"))
  end

  def test_current_catalog
    assert_equal("main", @connection.current_catalog)
  end

  def test_current_db_schema
    assert_equal("", @connection.current_db_schema)
  end

  def test_get_objects
    assert_equal([
                   [
                     "main",
                     [
                       {
                         "db_schema_name" => "",
                         "db_schema_tables" => [],
                       },
                     ],
                   ],
                 ],
                 @connection.get_objects.raw_records)
  end

  def test_vendor_name
    assert_equal("SQLite", @connection.vendor_name)
  end

  def test_vendor_version
    assert_equal("X.Y.Z", normalize_version(@connection.vendor_version))
  end

  def test_vendor_arrow_version
    assert_equal(nil, normalize_version(@connection.vendor_arrow_version))
  end

  def test_driver_name
    assert_equal("ADBC SQLite Driver", @connection.driver_name)
  end

  def test_driver_version
    assert_equal("X.Y.Z", normalize_version(@connection.driver_version))
  end

  def test_driver_arrow_version
    assert_equal("X.Y.Z", normalize_version(@connection.driver_arrow_version))
  end

  private
  def normalize_version(version)
    version&.gsub(/\Av?\d+\.\d+\.\d+(?:-SNAPSHOT)?\z/, "X.Y.Z")
  end
end
