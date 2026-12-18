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

from collections.abc import Iterator
from typing import Any

import pandas
import pyarrow
import pyarrow.lib

class AdbcRecordBatchReader(pyarrow.RecordBatchReader):
    def __init__(
        self, reader: pyarrow.RecordBatchReader, helper: _AdbcErrorHelper
    ) -> None: ...
    def close(self) -> None: ...
    def iter_batches_with_custom_metadata(
        self,
    ) -> Iterator[pyarrow.lib.RecordBatchWithMetadata]: ...
    def read_all(self) -> pyarrow.Table: ...
    def read_next_batch(self, *args: Any, **kwargs: Any) -> pyarrow.RecordBatch: ...
    def read_next_batch_with_custom_metadata(
        self,
    ) -> pyarrow.lib.RecordBatchWithMetadata: ...
    def read_pandas(self, *args: Any, **kwargs: Any) -> pandas.DataFrame: ...
    @property
    def schema(self) -> pyarrow.Schema: ...
    @classmethod
    def _import_from_c(cls, address: int) -> AdbcRecordBatchReader: ...
    def __enter__(self) -> AdbcRecordBatchReader: ...
    def __exit__(self, exc_info: Any, exc_val: Any, exc_tb: Any) -> None: ...
    def __iter__(self) -> AdbcRecordBatchReader: ...
    def __next__(self) -> pyarrow.RecordBatch: ...

class _AdbcErrorHelper:
    def check_error(self, exception: Exception) -> None: ...
