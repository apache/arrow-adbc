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

use std::sync::Arc;

use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, SchemaRef};

// TODO: Remove this alias once the minimum supported Arrow version is 60.1.0.
#[allow(deprecated)]
type StreamReader = arrow_array::ffi_stream::ArrowArrayStreamReader;

/// A record batch reader that holds its owning ADBC handle alive while the reader exists.
///
/// The inner Arrow stream is dropped before the owner so the handle remains valid
/// during both stream consumption and stream cleanup.
pub(super) struct LifetimeExtendingReader<T> {
    reader: StreamReader,
    _owner: Arc<T>,
}

impl<T> LifetimeExtendingReader<T> {
    pub(super) fn new(stream: FFI_ArrowArrayStream, owner: Arc<T>) -> Result<Self, ArrowError> {
        Ok(Self {
            reader: StreamReader::try_new(stream)?,
            _owner: owner,
        })
    }
}

impl<T> Iterator for LifetimeExtendingReader<T> {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.reader.next()
    }
}

impl<T> RecordBatchReader for LifetimeExtendingReader<T> {
    fn schema(&self) -> SchemaRef {
        self.reader.schema()
    }
}
