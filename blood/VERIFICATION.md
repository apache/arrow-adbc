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

# Blood verification inventory

Use the [build and test commands](README.md) to reproduce the checks. The
IDs below describe observable contracts for comparing bindings. A test
classification records evidence for the cases exercised, without implying
a proof. There is no model checker running over live handles.

## Sources and test keys

* **ADBC** refers to the [ADBC 1.1 C API](../c/include/arrow-adbc/adbc.h),
  including its option, object lifetime and error contracts. The
  [manager](../c/driver_manager/adbc_driver_manager_api.cc) dispatches to
  the driver. The [C validation suite](../c/validation) supplies lifecycle,
  metadata and statement scenarios.
* **Data** refers to the [Arrow C Data Interface](https://arrow.apache.org/docs/format/CDataInterface.html)
  and [columnar layout](https://arrow.apache.org/docs/format/Columnar.html).
  **Stream** refers to the [Arrow C Stream Interface](https://arrow.apache.org/docs/format/CStreamInterface.html).
* **ABI**, **Arrow** and **SQL** tests live in [abi_tests.blood](abi_tests.blood),
  [arrow_tests.blood](arrow_tests.blood) and [adbc_tests.blood](adbc_tests.blood).
  **Native** names functions in [bridge_test.c](bridge_test.c), a separate
  executable excluded from the package's C sources.

## Contracts

| ID | Source and invariant | Enforcement and evidence | Limit |
| --- | --- | --- | --- |
| ABI-1 | ADBC and Data/Stream structs, status codes and error sentinel agree. | Compiler-enforced C static assertions on sizes, alignment, offsets and constants. ABI layout test checks Blood sizes, alignment, constants and empty error. | Blood 0.0.26 exposes no public std.mem.offset_of. Field order on the Blood side is exercised indirectly. Only little-endian 64-bit targets. |
| LIFE-1 | ADBC New precedes Init where required. Release follows acquisition. Parents outlive children. | Delegated to the manager and driver. SQL release transitions, missing driver and statement reuse integration tests. | Parent ordering and live output replacement currently unenforced. Some invalid raw calls can crash. |
| LIFE-2 | Data and Stream require one release per owned object, independently for each successful output. | Runtime-checked callback presence, reverse-order defer and errdefer. Native test_stream counters, test_export and Arrow partial schema test. | Caller owns raw outputs. Failed stream callbacks do not transfer ownership. Producer cleanup and allocation failures inside native libraries are delegated. |
| BIND-1 | ADBC StatementBind and Data moves transfer native buffers while the source stays usable. | Runtime-checked nanoarrow full validation. SQL transactions and failed bind tests, Native test_bind counters for neither, one or both inputs moved. | Driver must clear moved callbacks. Raw bind-stream ownership is delegated and has no separate counter test. |
| STREAM-1 | Stream get_next distinguishes a live zero-row array, released end marker and nonzero failure. | Runtime-checked in Stream.next. Native test_stream exercises both callback errors and empty data. SQL statement reuse checks ordered results with four batch sizes. | Consumers must finish or release results before statement reuse. |
| STREAM-2 | Stream last error and ADBC ErrorFromArrayStream are borrowed until the next operation. | Runtime copy in Stream.diagnostic. Native test_stream checks copied message and binary details after release. | Caller must request a snapshot immediately after callback failure. The fallback supplies UNKNOWN when no ADBC status exists. |
| ARROW-1 | Data schema, struct shape, buffer counts, offsets, lengths and validity must agree before copying. | Runtime-checked by blood_adbc_validate and Arrow constructors. Native test_import uses bounded malformed arrays and misaligned offsets. Arrow empty schema test covers zero columns. | Buffer extents and pointer validity are delegated to trusted producers. Validation can scan a whole child even when only a slice is copied. |
| ARROW-2 | Data logical values, names, types, validity and row count survive copying and slicing. | Property-tested by the seeded flat matrix across 16 types. Byte comparison preserves NaNs and infinities. Native test_import and test_export independently check offsets and integer limits. SQL query reads after release. | Metadata is omitted. Nested and dictionary data require raw access. |
| ERROR-1 | ADBC_ERROR_INIT, five SQLSTATE bytes, message and binary details survive until copied. Release resets the error. | Runtime reset and owned snapshots. ABI initialization, verify.property SQLSTATE trials, SQL failed bind and Native test_stream. | Available fields depend on the driver. Do not release a borrowed stream error. |
| OPTION-1 | ADBC GetOption respects actual capacity. Text length includes NUL. Binary lengths exclude any added terminator. | Runtime capacity reset on each call. SQL database option tests cover zero, short and exact buffers, integer, double and missing keys. SQL autocommit and statement tests cover initialized getters. | Native writes are delegated to drivers. Driver-specific option types vary. |
| OPTION-2 | ADBC partitions and binding message accessors copy only when the whole payload fits. | Runtime bounds checks. Native main tests partition indices and binary data. SQL failed bind checks short message buffer. | Binding messages omit trailing NUL. Invalid partition indices return std.u64.MAX. |
| META-1 | ADBC GetInfo and GetObjects preserve omitted, empty and explicit arguments, including list termination. | Runtime marshalling. Native info and objects inspect pointers and terminators. SQL metadata tests include unsupported statistic names. | SQLite's C++ framework maps omitted and empty inputs to the same vector. |
| TXN-1 | ADBC autocommit defaults on. Explicit commit persists DDL and rollback undoes subsequent writes. | Delegated to SQLite and integration-tested by SQL autocommit and transactions tests. | No cross-connection isolation or other database coverage. |

## Ownership work deferred

The compiler checks mutable borrows of individual handles and the Manager
effect. Database, connection, statement and stream storage remain independent.
A caller can release a parent too soon, overwrite a live output, or invalidate
an outstanding result by executing again. Driver callback code and diagnostic
pointers can become invalid at release. A copied Blood batch has no such
dependency.

A linear handle with a consuming release could enforce one terminal operation.
It would need a defined ownership outcome when release fails. A scoped child
borrow could keep a parent alive and prevent statement mutation while a result
is active, but exclusive borrowing could also prevent concurrent siblings.
Explicit parent retention would allow siblings at the cost of runtime state,
as in the [Rust manager](../rust/driver_manager/src/lib.rs) with shared parent
references. The [Python manager](../python/adbc_driver_manager/adbc_driver_manager/_lib.pyx)
tracks open children and rejects premature close. A Blood design could combine
retention for connections with a scoped statement result and copy diagnostics
before returning from each operation.

Once that choice is settled, model bounded handle IDs, parent IDs, statement
generations, pending callbacks and owned inputs in a Blood `verify.Model`.
Explore create, initialize, bind, execute, consume, fail and release, including
partial moves on failure. Check that children imply live parents, results
match their statement generation, every buffer has one owner and terminal
states have no pending releases. Compare generated traces with instrumented
callbacks before claiming conformance.

## Recorded run

Linux x86-64, Blood 0.0.26 (9278c48e), Arrow and verify pinned by
[package.lock](package.lock), CMake 4.2.3, GCC 15.2 and Clang 21.1.8.
Built and installed this checkout's shared C manager and SQLite driver.
The README consumer ran in a separate workspace with an explicit FFI grant.
Frozen check and lint passed. All 13 tests passed normally and under Blood
ASan and UBSan. The standalone C fixture passed combined GCC ASan and UBSan.
The shared libraries used their ordinary CMake build. Sanitizer coverage
does not extend to every dependency or simulate allocator exhaustion.
