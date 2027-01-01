.. Licensed to the Apache Software Foundation (ASF) under one
.. or more contributor license agreements.  See the NOTICE file
.. distributed with this work for additional information
.. regarding copyright ownership.  The ASF licenses this file
.. to you under the Apache License, Version 2.0 (the
.. "License"); you may not use this file except in compliance
.. with the License.  You may obtain a copy of the License at
..
..   http://www.apache.org/licenses/LICENSE-2.0
..
.. Unless required by applicable law or agreed to in writing,
.. software distributed under the License is distributed on an
.. "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
.. KIND, either express or implied.  See the License for the
.. specific language governing permissions and limitations
.. under the License.

:orphan:

=================
PostgreSQL Driver
=================

.. adbc_driver_status:: ../../../c/driver/postgresql/README.md

The PostgreSQL driver provides access to any database that supports
the PostgreSQL wire format.  It wraps `libpq`_, the client library for
PostgreSQL.  The project owes credit to 0x0L's `pgeon`_ for the
overall approach.

.. note:: This project is not affiliated with PostgreSQL in any way.

.. _libpq: https://www.postgresql.org/docs/current/libpq.html
.. _pgeon: https://github.com/0x0L/pgeon

.. note:: Some older versions (<=1.11.0) of this driver had experimental
          support for Amazon Redshift, but this was removed in 1.11.0.  We
          recommend using the `Redshift-specific driver
          <https://adbc-drivers.org/drivers/redshift/>`__ from the ADBC
          Driver Foundry (a third party).

Installation
============

.. adbc_driver_installation:: ../../../c/driver/postgresql/README.md

Usage
=====

To connect to a database, supply the "uri" parameter when constructing
the :c:struct:`AdbcDatabase`.  This should be a `connection URI
<https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNSTRING>`_.

.. tab-set::

   .. tab-item:: C++
      :sync: cpp

      .. code-block:: cpp

         #include "arrow-adbc/adbc.h"

         // Ignoring error handling
         struct AdbcDatabase database;
         AdbcDatabaseNew(&database, nullptr);
         AdbcDatabaseSetOption(&database, "uri", "postgresql://localhost:5433", nullptr);
         AdbcDatabaseInit(&database, nullptr);

   .. tab-item:: Go
      :sync: go

      You must have `libadbc_driver_postgresql.so` on your LD_LIBRARY_PATH,
      or in the same directory as the executable when you run this. This
      requires CGO and loads the C++ ADBC postgresql driver.

      .. code-block:: go

         import (
            "context"

            "github.com/apache/arrow-adbc/go/adbc"
            "github.com/apache/arrow-adbc/go/adbc/drivermgr"
         )

         func main() {
            var drv drivermgr.Driver
            db, err := drv.NewDatabase(map[string]string{
               "driver": "adbc_driver_postgresql",
               adbc.OptionKeyURI: "postgresql://user:pass@localhost:5433/postgres",
            })
            if err != nil {
               // handle error
            }
            defer db.Close()

            cnxn, err := db.Open(context.Background())
            if err != nil {
               // handle error
            }
            defer cnxn.Close()
         }

   .. tab-item:: Python
      :sync: python

      .. code-block:: python

         import adbc_driver_postgresql.dbapi

         uri = "postgresql://user:pass@localhost:5433/postgres"
         with adbc_driver_postgresql.dbapi.connect(uri) as conn:
             pass

      For more examples, see :doc:`../python/recipe/postgresql`.

   .. tab-item:: R
      :sync: r

      .. code-block:: r

         library(adbcdrivermanager)

         # Use the driver manager to connect to a database
         uri <- Sys.getenv("ADBC_POSTGRESQL_TEST_URI")
         db <- adbc_database_init(adbcpostgresql::adbcpostgresql(), uri = uri)
         con <- adbc_connection_init(db)

Supported Features
==================

The PostgreSQL driver supports features defined in the ADBC API specification
1.0.0.

COPY query execution
--------------------

The PostgreSQL driver executes queries with ``COPY`` for best performance.
PostgreSQL does not support this for all queries, however (such as ``SHOW``).
The optimization can be disabled by the statement option
``adbc.postgresql.use_copy``.  For an example, see
:ref:`recipe-postgresql-statement-nocopy`.

Bulk Ingestion
--------------

Bulk ingestion is supported.  The mapping from Arrow types to
PostgreSQL types is the same as below.

Partitioned Result Sets
-----------------------

Partitioned result sets are not supported.

Transactions
------------

Transactions are supported.

Type Support
------------

PostgreSQL allows defining new types at runtime, so the driver must
build a mapping of available types.  This is currently done once at
startup.

Type support is currently limited depending on the type and whether it is
being read or written.

.. list-table:: Arrow type to PostgreSQL type mapping
   :header-rows: 1

   * - Arrow Type
     - As Bind Parameter
     - In Bulk Ingestion [#bulk-ingestion]_

   * - binary
     - BYTEA
     - BYTEA

   * - bool
     - BOOLEAN
     - BOOLEAN

   * - date32
     - DATE
     - DATE

   * - date64
     - ❌
     - ❌

   * - dictionary
     - (as unpacked type)
     - (as unpacked type, only for binary/string)

   * - duration
     - INTERVAL
     - INTERVAL

   * - float32
     - REAL
     - REAL

   * - float64
     - DOUBLE PRECISION
     - DOUBLE PRECISION

   * - int8
     - SMALLINT
     - SMALLINT

   * - int16
     - SMALLINT
     - SMALLINT

   * - int32
     - INTEGER
     - INTEGER

   * - int64
     - BIGINT
     - BIGINT

   * - large_binary
     - ❌
     - ❌

   * - large_string
     - TEXT
     - TEXT

   * - month_day_nano_interval
     - INTERVAL
     - INTERVAL

   * - string
     - TEXT
     - TEXT

   * - timestamp
     - TIMESTAMP [#timestamp]_
     - TIMESTAMP/TIMESTAMP WITH TIMEZONE

.. list-table:: PostgreSQL type to Arrow type mapping
   :header-rows: 1

   * - PostgreSQL Type
     - In Result Set

   * - ARRAY
     - list
   * - BIGINT
     - int64
   * - BINARY
     - binary
   * - BOOLEAN
     - bool
   * - CHAR
     - utf8
   * - DATE
     - date32
   * - DOUBLE PRECISION
     - float64
   * - INTEGER
     - int32
   * - INTERVAL
     - month_day_nano_interval
   * - JSON
     - utf8 (extension<arrow.json>)
   * - JSONB
     - utf8 (extension<arrow.json>)
   * - NUMERIC
     - utf8 (default), decimal128, decimal256, or float64 [#numeric-utf8]_
   * - REAL
     - float32
   * - SMALLINT
     - int16
   * - TEXT
     - utf8
   * - TIME
     - time64
   * - TIMESTAMP WITH TIME ZONE
     - timestamp[unit, UTC]
   * - TIMESTAMP WITHOUT TIME ZONE
     - timestamp[unit]
   * - VARCHAR
     - utf8

.. [#bulk-ingestion] This is the data type used when creating/appending to a
                     table from Arrow data via the bulk ingestion feature.

.. [#numeric-utf8] NUMERIC defaults to string output. Set
                   ``adbc.postgresql.query.number_type`` to ``decimal`` or ``float64``
                   for columns with declared precision and scale. Decimal output uses
                   decimal128 through precision 38 and decimal256 through precision 76.
                   Unconstrained NUMERIC and decimal requests above precision 76 use
                   ``adbc.postgresql.query.number_unbounded_type`` (default ``string``,
                   optionally ``float64``). Decimal reads fail on NaN unless
                   ``adbc.postgresql.query.number_nan_behavior`` is set to ``null``.
                   Statements inherit these options from the connection at creation
                   and support individual overrides.

.. [#timestamp] When binding a timestamp value, the time zone (if present) is
                ignored.  The value will be converted to microseconds and
                adjusted to the PostgreSQL epoch (2000-01-01) and so may
                overflow/underflow; an error will be returned if this would be
                the case.

Result Field Metadata
~~~~~~~~~~~~~~~~~~~~~

The driver attaches the following PostgreSQL metadata to Arrow result fields:

``POSTGRESQL:type``
    The PostgreSQL type name, such as ``int4`` or ``numeric``.

``POSTGRESQL:typmod``
    The type modifier for a top-level numeric column, returned by
    `PQfmod <https://www.postgresql.org/docs/18/libpq-exec.html#LIBPQ-PQFMOD>`_,
    as a signed decimal string.  Encodes precision and scale using
    PostgreSQL's `numeric typmod encoding
    <https://github.com/postgres/postgres/blob/REL_18_0/src/backend/utils/adt/numeric.c#L891-L947>`_.
    Value is ``-1`` if no modifier is available.

Unknown Types
~~~~~~~~~~~~~

Types without direct Arrow equivalents can still be returned by the driver.
In this case, the Arrow type will be binary, and the contents will be the raw
bytes as provided by the PostgreSQL wire protocol.

For Arrow implementations that support the :external:doc:`Opaque canonical
extension type <format/CanonicalExtensions>`, the extension type metadata is
also always present.  This helps differentiate when the driver intentionally
returned a binary column from when it returned a binary column as a fallback.

.. warning:: Currently, the driver also attaches a metadata key named
             ``ADBC:postgresql:typname`` to the schema field of the unknown
             column, but this has been deprecated in favor of the Opaque type
             and you should not rely on this key continuing to exist.

Resolving Composite and User-Defined Types
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

PostgreSQL allows users to define their own types. On top of that, databases
may use the PostgreSQL wire protocol and binary format but not necessarily the
same data types. The driver has to somehow determine which Arrow type to use
for a given PostgreSQL type.

By default, the driver will query system tables upon initial connection to
determine the type mapping, and to be able to understand user-defined and
composite types. This can result in a significant startup cost, however,
especially if the database contains many tables, columns, and/or user-defined
types; some users have reported that initial connection takes several minutes!
(Note that in PostgreSQL, every table automatically has a user-defined type
defined for it.)

Starting in driver version 1.13 (ADBC release 25), the driver now has an
alternative: by setting the database option
``adbc.postgresql.type_resolver_mode`` to ``builtin`` on initial connect, the
driver will skip these queries and instead use a hardcoded table of *type
OIDs*. In this mode, the driver will be unable to read composite and
user-defined types, because it does not have the necessary information. We
cannot guarantee compatibility with non-PostgreSQL database vendors that use
the PostgreSQL wire protocol in this mode.

We plan to improve support here: eventually, the driver will start with the
hardcoded type table and will fetch type information on-the-fly as necessary.

Software Versions & Vendor Compatibility
========================================

For Python wheels, the shipped version of the PostgreSQL client libraries is
18.4.  For conda-forge packages, the version of libpq is the same as the
version of libpq in your Conda environment.

The PostgreSQL driver is tested against the following DBMSes, which all use
the PostgreSQL wire protocol:

- PostgreSQL (version 15 through 19)
- Citus
- CockroachDB
- CrateDB
- Google AlloyDB Omni
- Materialize
- ParadeDB
- TimescaleDB
- YugabyteDB

Note that for vendors besides PostgreSQL, certain features and/or data types
may not be supported. In particular, COPY query execution (see above) is often
not supported.

We are aware that the driver is not currently compatible with the following
vendors:

- CedarDB v2026-8-13 (unless the "builtin" type resolver is used, see above)

The driver does not and will not support the following vendors:

- Amazon Redshift (note that a dedicated driver is available for Redshift from
  a third party, see :ref:`driver-table`)
