<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# ADBC driver manager for Blood

This experimental package binds the ADBC 1.1 C driver manager. Driver discovery,
loading and option handling use the same implementation as other C clients.
The bridge builds against this checkout's ADBC header and vendored nanoarrow.
Use a 64-bit little-endian target and Blood 0.0.26.

## Build and test on Linux

From this directory, with CMake, a C/C++ toolchain, Blood and the SQLite
development headers installed, run

```sh
build=$(mktemp -d)
cmake -S ../c -B "$build" -DADBC_DRIVER_MANAGER=ON -DADBC_DRIVER_SQLITE=ON \
  -DADBC_BUILD_STATIC=OFF -DCMAKE_INSTALL_LIBDIR=lib \
  -DCMAKE_INSTALL_PREFIX="$build/install"
cmake --build "$build" -j4
cmake --install "$build"
mkdir -p vendor/lib
cp -L "$build"/install/lib/*.so* vendor/lib/
export LD_LIBRARY_PATH="$PWD/vendor/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
blood check --frozen
blood lint --frozen
blood test --frozen
cc -g -fsanitize=address,undefined bridge_test.c -Lvendor/lib -ladbc_driver_manager -o "$build/bridge_test"
"$build/bridge_test"
```

Blood rejects symlinks under the source directory. Keep the build outside
the package and dereference the shared library links when copying. You can
remove the temporary build directory after the native test. SQLite is only
needed for integration tests and the example. With Clang and compiler-rt
installed, also run `blood test --frozen --asan` and `blood test --frozen --ubsan`.
See [verification](VERIFICATION.md) for coverage and remaining gaps.

## Example

In a workspace containing this checkout's `blood` directory and an
`example` sibling, use this `example/package.blood`.

```blood
Package {
    name: "example"
    entry: "example.main"
    deps: [Dep { name: "adbc", source: .Path { path: "../blood" }, allow_ffi: true }]
}
```

Save the following as `example/main.blood`. Run `blood pkg lock` and
`blood run --frozen example.main` from the workspace root. Exit status zero
means the query returned 42. This short example ignores cleanup statuses.

```blood
namespace example

pub fn main() -> u8 {
    provide { adbc.Manager } {
        let err = adbc.Error.empty()
        defer adbc.Manager.release_error(mut err)
        let db = adbc.Database.empty()
        if adbc.Manager.database_new(mut db, mut err) != adbc.OK { return 1 }
        defer {
            adbc.Manager.release_error(mut err)
            let _ = adbc.Manager.database_release(mut db, mut err)
        }
        if adbc.Manager.database_set_option(mut db, c"driver", c"adbc_driver_sqlite", mut err) != adbc.OK { return 1 }
        if adbc.Manager.database_init(mut db, mut err) != adbc.OK { return 1 }
        let conn = adbc.Connection.empty()
        if adbc.Manager.connection_new(mut conn, mut err) != adbc.OK { return 1 }
        defer {
            adbc.Manager.release_error(mut err)
            let _ = adbc.Manager.connection_release(mut conn, mut err)
        }
        if adbc.Manager.connection_init(mut conn, mut db, mut err) != adbc.OK { return 1 }
        let stmt = adbc.Statement.empty()
        if adbc.Manager.statement_new(mut conn, mut stmt, mut err) != adbc.OK { return 1 }
        defer {
            adbc.Manager.release_error(mut err)
            let _ = adbc.Manager.statement_release(mut stmt, mut err)
        }
        if adbc.Manager.statement_set_sql_query(mut stmt, c"SELECT 42", mut err) != adbc.OK { return 1 }
        let stream = adbc.Stream.empty()
        let rows: i64 = 0
        if adbc.Manager.statement_execute_query(mut stmt, mut stream, mut rows, mut err) != adbc.OK { return 1 }
        defer adbc.Manager.release_stream(mut stream)
        let .Some(batch) = stream.next() ?? .None else { return 1 }
        let .Primitive(values) = batch.column(0) else { return 1 }
        if values.i64_at(0) == 42 { 0 } else { 1 }
    }
}
```

## Ownership and diagnostics

See [adbc_tests.blood](adbc_tests.blood) for complete examples. A consuming
package must grant the adbc dependency `allow_ffi: true` and provide
`adbc.Manager`. Its low-level operations follow the C API and return ADBC
status codes. Initialize outputs with `.empty()` and check each status before
using the output. Read an error with `Manager.error_message` before calling
`Manager.release_error`. Message and partition accessors return the required
byte count and copy only when the supplied slice is large enough.

- Create a database, set its `driver` option and any driver-specific options,
  then initialize it. Create and initialize a connection before creating a statement.
- Set SQL and optionally prepare it. `Statement.bind_batch` copies parameters
  into native buffers. The caller retains the Blood batch. The raw bind and
  bind-stream calls allow the driver to move inputs. Release any remaining
  live callbacks after the call, including on failure. Never release a moved
  resource through an earlier copy.
- Use `Manager.execute_update` for updates or `Manager.statement_execute_query`
  to obtain a stream. `Stream.next()` returns an owned Arrow record batch or
  `.None` at end of stream. Read stream diagnostics with `Manager.stream_error`
  before the next stream operation. After a callback failure,
  `stream.diagnostic()?` copies the ADBC error or falls back to the stream
  message. Use `err.diagnostic(status)?` before releasing an ADBC error.
  Both snapshots own their message, SQLSTATE and binary details.
- Release the stream before reusing the statement. Release statements,
  connections and databases in that order, including on error paths. Low-level
  callers must also release any schemas, arrays and partitions they acquire.

The Blood Arrow conversion supports flat null, boolean, signed and unsigned
integer, float32/64, UTF-8 and binary columns, including large offsets.
It preserves names, nullability and values. Schema and field metadata are
omitted. Nested, dictionary, temporal and decimal types require the raw
C Data interface. This includes some metadata result sets such as GetObjects.
Only load trusted drivers, since C Data buffers carry no allocation bounds.

`conn.get_info` accepts `.None` (all codes), `.Some([])` (a non-null
zero-length selection), or `.Some([0])` (vendor name). `conn.get_objects`
takes an optional list of table type strings after the table name. The
bridge appends the native null pointer. SQLite's framework treats an empty
list like an omitted one for both calls. Read these nested results with
the raw stream callbacks.
