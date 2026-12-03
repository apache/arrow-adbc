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

module ADBC
  module StatementOperations
    def ingest(table_name,
               values,
               mode: :create,
               catalog: nil,
               db_schema: nil,
               temporary: nil)
      self.ingest_target_table = table_name
      self.ingest_mode = mode
      self.ingest_target_catalog = catalog unless catalog.nil?
      self.ingest_target_db_schema = db_schema unless db_schema.nil?
      self.ingest_temporary = temporary unless temporary.nil?
      bind(values) do
        execute(need_result: false)
      end
    end

    def query(sql, &block)
      self.sql_query = sql
      execute(&block)
    end
  end
end
