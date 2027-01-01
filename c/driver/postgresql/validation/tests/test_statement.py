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

import math

import adbc_drivers_validation.tests.statement as test_statement
import pyarrow
import pytest

import adbc_driver_manager

from . import postgresql


def pytest_generate_tests(metafunc) -> None:
    vendor = metafunc.config.getoption("vendor")
    return test_statement.generate_tests([postgresql.get_quirks(vendor)], metafunc)


class TestStatement(test_statement.TestStatement):
    def test_rows_affected(self, driver, conn) -> None:
        if isinstance(driver, postgresql.CrateDBQuirks):
            pytest.xfail(
                "CrateDB does not make writes immediately visible, and the upstream "
                "test provides no REFRESH TABLE hook"
            )
        super().test_rows_affected(driver, conn)

    @pytest.mark.parametrize("use_copy", ["true", "false"])
    def test_numeric_options(self, driver, conn, use_copy) -> None:
        if isinstance(driver, (postgresql.CedarDBQuirks, postgresql.CrateDBQuirks)):
            pytest.skip("vendor rejects NUMERIC NaN")
        if isinstance(driver, postgresql.CockroachDBQuirks) and use_copy == "true":
            pytest.skip("CockroachDB does not support binary COPY TO")
        prefix = "adbc.postgresql.query."
        conn.adbc_connection.set_options(**{prefix + "number_type": "float64"})
        with conn.cursor() as inherited, conn.cursor() as overridden:
            for cur in (inherited, overridden):
                cur.adbc_statement.set_options(**{"adbc.postgresql.use_copy": use_copy})
            overridden.adbc_statement.set_options(
                **{
                    prefix + "number_type": "decimal",
                    prefix + "number_unbounded_type": "float64",
                }
            )
            query = "SELECT 'NaN'::numeric(9,2) AS fixed, 'NaN'::numeric AS unbounded"
            inherited.execute(query)
            fixed, unbounded = inherited.fetchone()
            assert math.isnan(fixed)
            assert unbounded == "nan"
            with pytest.raises(
                (adbc_driver_manager.Error, pyarrow.ArrowInvalid), match="NaN"
            ):
                overridden.execute(query)
                overridden.fetchall()
            overridden.adbc_statement.set_options(
                **{prefix + "number_nan_behavior": "null"}
            )
            overridden.execute(query)
            fixed, unbounded = overridden.fetchone()
            assert fixed is None
            assert math.isnan(unbounded)
