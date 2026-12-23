/*
* Licensed to the Apache Software Foundation (ASF) under one or more
* contributor license agreements.  See the NOTICE file distributed with
* this work for additional information regarding copyright ownership.
* The ASF licenses this file to You under the Apache License, Version 2.0
* (the "License"); you may not use this file except in compliance with
* the License.  You may obtain a copy of the License at
*
*    http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing, software
* distributed under the License is distributed on an "AS IS" BASIS,
* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
* See the License for the specific language governing permissions and
* limitations under the License.
*/

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.ComponentModel;
using System.Data;
using System.Data.Common;
using System.Data.SqlTypes;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow.Adbc.Client;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Moq;
using Xunit;
using AdbcClient = Apache.Arrow.Adbc.Client;

namespace Apache.Arrow.Adbc.Tests.Client
{
    public class ClientTests
    {
        [Theory]
        [InlineData(DecimalBehavior.OverflowDecimalAsString, "79228162514264337593543950335", 29, 0, typeof(decimal))]
        [InlineData(DecimalBehavior.OverflowDecimalAsString, "792281625142643375935439503351", 30, 0, typeof(string))]
        [InlineData(DecimalBehavior.UseSqlDecimal, "792281625142643375935439503351", 30, 0, typeof(SqlDecimal))]
        public void TestDecimalValues(DecimalBehavior decimalBehavior, string value, int precision, int scale, Type expectedType)
        {
            AdbcDataReader rdr = GetMoqDataReader(decimalBehavior, value, precision, scale);
            Assert.True(rdr.Read());
            object rdrValue = rdr.GetValue(0);

            Assert.True(rdrValue.GetType().Equals(expectedType));
        }

        /// <summary>
        /// Demonstrates the OnGetValue method of an AdbcDataReader.
        /// </summary>
        /// <param name="treatIntegersAsStrings">True/False to treat integers as strings.</param>
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public void TestOnGetValue(bool treatIntegersAsStrings)
        {
            AdbcDataReader rdr = GetMoqDataReaderForIntegers();

            if (treatIntegersAsStrings)
            {
                rdr.OnGetValue += (o, e) =>
                {
                    if (o != null)
                    {
                        Int32Array? ints = o as Int32Array;

                        if (ints != null)
                        {
                            int? value = ints.GetValue(e);

                            if (value.HasValue)
                                return value.Value.ToString();
                            else
                                return string.Empty;
                        }
                    }

                    return string.Empty;
                };
            }

            while (rdr.Read())
            {
                object? rdrValue = rdr.GetValue(0);

                if (treatIntegersAsStrings)
                {
                    Assert.True(rdrValue.GetType().Equals(typeof(string)));
                }
                else
                {
                    if (rdrValue != DBNull.Value)
                        Assert.True(rdrValue.GetType().Equals(typeof(int)));
                }
            }
        }

        [Fact]
        public void TestIsDBNull()
        {
            AdbcDataReader rdr = GetMoqDataReaderForIntegers();

            List<bool> isNull = new List<bool>();
            while (rdr.Read())
            {
                isNull.Add(rdr.IsDBNull(0));
            }

            Assert.Equal(new[] { false, false, false, true, false }, isNull);
        }

        private AdbcDataReader GetMoqDataReader(DecimalBehavior decimalBehavior, string value, int precision, int scale)
        {
            SqlDecimal sqlDecimal = SqlDecimal.Parse(value);

            List<KeyValuePair<string, string>> metadata = new List<KeyValuePair<string, string>>();
            metadata.Add(new KeyValuePair<string, string>("precision", precision.ToString()));
            metadata.Add(new KeyValuePair<string, string>("scale", scale.ToString()));

            List<Field> fields = new List<Field>();
            fields.Add(new Field("Decimal128t", new Decimal128Type(precision, scale), true, metadata));

            Schema schema = new Schema(fields, metadata);
            Decimal128Array.Builder builder = new Decimal128Array.Builder(new Decimal128Type(precision, scale));
            builder.Append(sqlDecimal);
            Decimal128Array array = builder.Build();

            List<IArrowArray> values = new List<IArrowArray>() { array };

            List<RecordBatch> records = new List<RecordBatch>()
            {
                new RecordBatch(schema, values, array.Length)
            };

            MockArrayStream mockArrayStream = new MockArrayStream(schema, records);
            QueryResult queryResult = new QueryResult(1, mockArrayStream);

            Mock<AdbcStatement> mockStatement = new Mock<AdbcStatement>();
            mockStatement.Setup(x => x.ExecuteQuery()).Returns(queryResult); ;

            Adbc.Client.AdbcConnection mockConnection = new Adbc.Client.AdbcConnection();
            mockConnection.DecimalBehavior = decimalBehavior;

            AdbcCommand cmd = new AdbcCommand(mockStatement.Object, mockConnection);

            AdbcDataReader reader = cmd.ExecuteReader();
            return reader;
        }

        private AdbcDataReader GetMoqDataReaderForIntegers()
        {
            List<KeyValuePair<string, string>> metadata = new List<KeyValuePair<string, string>>();
            List<Field> fields = new List<Field>();
            fields.Add(new Field("TestIntegers", new Int32Type(), true, metadata));

            Schema schema = new Schema(fields, metadata);
            Int32Array.Builder numbersBuilder = new Int32Array.Builder();
            numbersBuilder.AppendRange(new List<int>() { 1, 2, 3 });
            numbersBuilder.AppendNull(); //null for #4
            numbersBuilder.Append(5);

            Int32Array numbersArray = numbersBuilder.Build();

            List<IArrowArray> values = new List<IArrowArray>() { numbersArray };

            List<RecordBatch> records = new List<RecordBatch>()
            {
                new RecordBatch(schema, values, numbersArray.Length)
            };

            MockArrayStream mockArrayStream = new MockArrayStream(schema, records);
            QueryResult queryResult = new QueryResult(1, mockArrayStream);

            Mock<AdbcStatement> mockStatement = new Mock<AdbcStatement>();
            mockStatement.Setup(x => x.ExecuteQuery()).Returns(queryResult); ;

            Adbc.Client.AdbcConnection mockConnection = new Adbc.Client.AdbcConnection();

            AdbcCommand cmd = new AdbcCommand(mockStatement.Object, mockConnection);

            AdbcDataReader reader = cmd.ExecuteReader();
            return reader;
        }

        [Theory]
        [InlineData("(adbc.driver.value, 1, s)", "adbc.driver.value", 1, "s", true)]
        [InlineData("(somevalue,10, ms)", "somevalue", 10, "ms", true)]
        [InlineData("(somevalue,10, s)", "somevalue", 10, "s", true)]
        [InlineData("somevalue,10, s)", null, null, null, false)]
        [InlineData("(somevalue,10, s", null, null, null, false)]
        [InlineData("(some.value_goes.here,99,Q)", null, null, null, false)]
        [InlineData("some.value_goes.here,99,Q", null, null, null, false)]
        public void TestTimeoutParsing(string value, string? driverPropertyName, int? timeout, string? unit, bool success)
        {
            if (!success)
            {
                try
                {
                    ConnectionStringParser.ParseTimeoutValue(value);
                }
                catch (ArgumentOutOfRangeException) { }
                catch (InvalidOperationException) { }
                catch
                {
                    Assert.Fail("Unknown exception found");
                }
            }
            else
            {
                Assert.True(driverPropertyName != null);
                Assert.True(timeout != null);
                Assert.True(unit != null);

                TimeoutValue timeoutValue = ConnectionStringParser.ParseTimeoutValue(value);

                Assert.Equal(driverPropertyName, timeoutValue.DriverPropertyName);
                Assert.Equal(timeout, timeoutValue.Value);
                Assert.Equal(unit, timeoutValue.Units);
            }
        }

        [Theory]
        [ClassData(typeof(ConnectionParsingTestData))]
        internal void TestConnectionStringParsing(ConnectionStringExample connectionStringExample)
        {
            AdbcClient.AdbcConnection cn = new AdbcClient.AdbcConnection(connectionStringExample.ConnectionString);

            Mock<AdbcStatement> mockStatement = new Mock<AdbcStatement>();
            AdbcCommand cmd = new AdbcCommand(mockStatement.Object, cn);

            Assert.True(cn.StructBehavior == connectionStringExample.ExpectedStructBehavior);
            Assert.True(cn.DecimalBehavior == connectionStringExample.ExpectedDecimalBehavior);
            Assert.True(cn.ConnectionTimeout == connectionStringExample.ConnectionTimeout);

            if (!string.IsNullOrEmpty(connectionStringExample.CommandTimeoutProperty))
            {
                Assert.Equal(connectionStringExample.CommandTimeoutProperty, cmd.AdbcCommandTimeoutProperty);
                Assert.Equal(connectionStringExample.CommandTimeout, cmd.CommandTimeout);
            }
            else
            {
                Assert.Null(cmd.AdbcCommandTimeoutProperty);
            }
        }

        [Fact]
        public void ReadAsyncDoesNotDeadlockOnASynchronizationContext()
        {
            const int timeoutMilliseconds = 30_000; // generous for loaded CI runners; a real deadlock never completes
            const int expectedRows = 4;

            using ManualResetEventSlim finished = new ManualResetEventSlim(false);
            int rows = 0;
            Exception? failure = null;

            Thread thread = new Thread(() =>
            {
                PumpingSynchronizationContext context = new PumpingSynchronizationContext();
                SynchronizationContext.SetSynchronizationContext(context);

                context.Post(async _ =>
                {
                    try
                    {
                        // syncOnlyDriver: a regressed build must reach ReadAsync, not throw earlier.
                        AsyncReaderFixture fixture = AsyncReaderFixture.Create(
                            batchCount: 2,
                            rowsPerBatch: 2,
                            syncOnlyDriver: true);

                        using (DbDataReader reader = await fixture.Command.ExecuteReaderAsync())
                        {
                            while (await reader.ReadAsync())
                            {
                                rows++;
                            }
                        }
                    }
                    catch (Exception ex)
                    {
                        failure = ex;
                    }

                    finished.Set();
                    context.Complete();
                }, null);

                context.Pump();
            });

            thread.IsBackground = true;
            thread.Start();

            Assert.True(finished.Wait(timeoutMilliseconds), "ReadAsync deadlocked on a SynchronizationContext");
            Assert.Null(failure);
            Assert.Equal(expectedRows, rows);
        }

        [Fact]
        public async Task ExecuteReaderAsyncUsesTheAsyncStatementPath()
        {
            AsyncReaderFixture fixture = AsyncReaderFixture.Create(batchCount: 1, rowsPerBatch: 1);

            using (DbDataReader reader = await fixture.Command.ExecuteReaderAsync())
            {
            }

            fixture.Statement.Verify(x => x.ExecuteQueryAsync(It.IsAny<CancellationToken>()), Times.Once);
            fixture.Statement.Verify(x => x.ExecuteQuery(), Times.Never);
        }

        [Fact]
        public async Task ExecuteReaderAsyncPassesTheCancellationTokenToTheStatement()
        {
            AsyncReaderFixture fixture = AsyncReaderFixture.Create(batchCount: 1, rowsPerBatch: 1);

            using CancellationTokenSource cts = new CancellationTokenSource();
            using (DbDataReader reader = await fixture.Command.ExecuteReaderAsync(cts.Token))
            {
            }

            fixture.Statement.Verify(x => x.ExecuteQueryAsync(cts.Token), Times.Once);
        }

        [Fact]
        public async Task ExecuteNonQueryAsyncUsesTheAsyncStatementPath()
        {
            Mock<AdbcStatement> mockStatement = new Mock<AdbcStatement>();
            mockStatement
                .Setup(x => x.ExecuteUpdateAsync(It.IsAny<CancellationToken>()))
                .Returns(Task.FromResult(new UpdateResult(7)));

            AdbcCommand command = new AdbcCommand(mockStatement.Object, new AdbcClient.AdbcConnection());

            using CancellationTokenSource cts = new CancellationTokenSource();
            Assert.Equal(7, await command.ExecuteNonQueryAsync(cts.Token));

            mockStatement.Verify(x => x.ExecuteUpdateAsync(cts.Token), Times.Once);
            mockStatement.Verify(x => x.ExecuteUpdate(), Times.Never);
        }

        [Fact]
        public async Task ExecuteNonQueryAsyncFallsBackToSyncExecuteUpdate()
        {
            Mock<AdbcStatement> mockStatement = new Mock<AdbcStatement>() { CallBase = true };
            mockStatement.Setup(x => x.ExecuteUpdate()).Returns(new UpdateResult(3));

            AdbcCommand command = new AdbcCommand(mockStatement.Object, new AdbcClient.AdbcConnection());

            Assert.Equal(3, await command.ExecuteNonQueryAsync());
        }

        [Fact]
        public void CancelForwardsToTheStatement()
        {
            Mock<AdbcStatement> mockStatement = new Mock<AdbcStatement>();
            AdbcCommand command = new AdbcCommand(mockStatement.Object, new AdbcClient.AdbcConnection());

            command.Cancel();

            mockStatement.Verify(x => x.Cancel(), Times.Once);
        }

        [Fact]
        public void CancelDoesNotThrowWhenTheDriverCannotCancel()
        {
            // The base AdbcStatement.Cancel throws NotImplemented
            Mock<AdbcStatement> mockStatement = new Mock<AdbcStatement>() { CallBase = true };
            AdbcCommand command = new AdbcCommand(mockStatement.Object, new AdbcClient.AdbcConnection());

            command.Cancel();
        }

        [Fact]
        public async Task ExecuteNonQueryAsyncHonorsAPreCancelledToken()
        {
            Mock<AdbcStatement> mockStatement = new Mock<AdbcStatement>();
            AdbcCommand command = new AdbcCommand(mockStatement.Object, new AdbcClient.AdbcConnection());

            using CancellationTokenSource cts = new CancellationTokenSource();
            cts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => command.ExecuteNonQueryAsync(cts.Token));
            mockStatement.Verify(x => x.ExecuteUpdateAsync(It.IsAny<CancellationToken>()), Times.Never);
        }

        [Fact]
        public async Task ReadAsyncPassesTheCancellationTokenToTheStream()
        {
            AsyncReaderFixture fixture = AsyncReaderFixture.Create(batchCount: 2, rowsPerBatch: 1);

            using CancellationTokenSource cts = new CancellationTokenSource();
            using DbDataReader reader = await fixture.Command.ExecuteReaderAsync(cts.Token);

            Assert.True(await reader.ReadAsync(cts.Token));
            Assert.Equal(cts.Token, fixture.Stream.LastToken);

            cts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => reader.ReadAsync(cts.Token));
        }

        [Fact]
        public async Task ReadAsyncRethrowsAfterAMidStreamErrorInsteadOfServingStaleRows()
        {
            AsyncReaderFixture fixture = AsyncReaderFixture.Create(batchCount: 2, rowsPerBatch: 2, throwAtCall: 1);

            using DbDataReader reader = await fixture.Command.ExecuteReaderAsync();

            Assert.True(await reader.ReadAsync());
            Assert.True(await reader.ReadAsync());

            await Assert.ThrowsAsync<InvalidOperationException>(() => reader.ReadAsync());
            await Assert.ThrowsAsync<InvalidOperationException>(() => reader.ReadAsync());
        }

        [Fact]
        public async Task ExecuteReaderAsyncStillWorksWhenTheDriverOnlyOverridesExecuteQuery()
        {
            const int batchCount = 2;
            const int rowsPerBatch = 2;
            int expectedRows = batchCount * rowsPerBatch;

            AsyncReaderFixture fixture = AsyncReaderFixture.Create(batchCount, rowsPerBatch, syncOnlyDriver: true);

            int rows = 0;

            using (DbDataReader reader = await fixture.Command.ExecuteReaderAsync())
            {
                while (await reader.ReadAsync())
                {
                    rows++;
                }
            }

            Assert.Equal(expectedRows, rows);
            fixture.Statement.Verify(x => x.ExecuteQuery(), Times.Once);
        }

        [Fact]
        public void ReadStillDrainsAnAsynchronousStream()
        {
            const int batchCount = 2;
            const int rowsPerBatch = 3;
            int expectedRows = batchCount * rowsPerBatch;

            AsyncReaderFixture fixture = AsyncReaderFixture.Create(batchCount, rowsPerBatch, syncOnlyDriver: true);

            int rows = 0;

            using (AdbcDataReader reader = fixture.Command.ExecuteReader())
            {
                while (reader.Read())
                {
                    rows++;
                }
            }

            Assert.Equal(expectedRows, rows);
        }

        private static (
            Mock<AdbcDriver> Driver,
            Mock<AdbcDatabase> Database,
            Mock<Adbc.AdbcConnection> InnerConnection,
            AdbcClient.AdbcConnection Connection) CreateMockConnection()
        {
            Mock<Adbc.AdbcConnection> mockConnection = new Mock<Adbc.AdbcConnection>();
            Mock<AdbcDatabase> mockDatabase = new Mock<AdbcDatabase>();
            mockDatabase.Setup(x => x.Connect(It.IsAny<IReadOnlyDictionary<string, string>?>())).Returns(mockConnection.Object);

            Mock<AdbcDriver> mockDriver = new Mock<AdbcDriver>();
            mockDriver.Setup(x => x.Open(It.IsAny<IReadOnlyDictionary<string, string>>())).Returns(mockDatabase.Object);

            Dictionary<string, string> parameters = new Dictionary<string, string> { ["uri"] = "test" };
            AdbcClient.AdbcConnection connection = new AdbcClient.AdbcConnection(mockDriver.Object, parameters, new Dictionary<string, string>());

            return (mockDriver, mockDatabase, mockConnection, connection);
        }

        [Fact]
        public void DisposeDisposesOwnedConnectionAndDatabaseInOrder()
        {
            List<string> disposed = new List<string>();
            (Mock<AdbcDriver> mockDriver, Mock<AdbcDatabase> mockDatabase, Mock<Adbc.AdbcConnection> mockConnection, AdbcClient.AdbcConnection connection) =
                CreateMockConnection();
            mockConnection.Setup(x => x.Dispose()).Callback(() => disposed.Add("connection"));
            mockDatabase.Setup(x => x.Dispose()).Callback(() => disposed.Add("database"));

            connection.Open();
            connection.Dispose();
            connection.Dispose();

            Assert.Equal(ConnectionState.Closed, connection.State);
            Assert.Equal(new[] { "connection", "database" }, disposed);
            mockConnection.Verify(x => x.Dispose(), Times.Once);
            mockDatabase.Verify(x => x.Dispose(), Times.Once);
            mockDriver.Verify(x => x.Dispose(), Times.Never);
        }

        [Fact]
        public void CloseDisposesOwnedConnectionAndDatabaseAndAllowsReopen()
        {
            Mock<Adbc.AdbcConnection> mockConnection1 = new Mock<Adbc.AdbcConnection>();
            Mock<AdbcDatabase> mockDatabase1 = new Mock<AdbcDatabase>();
            mockDatabase1.Setup(x => x.Connect(It.IsAny<IReadOnlyDictionary<string, string>?>())).Returns(mockConnection1.Object);

            Mock<Adbc.AdbcConnection> mockConnection2 = new Mock<Adbc.AdbcConnection>();
            Mock<AdbcDatabase> mockDatabase2 = new Mock<AdbcDatabase>();
            mockDatabase2.Setup(x => x.Connect(It.IsAny<IReadOnlyDictionary<string, string>?>())).Returns(mockConnection2.Object);

            Mock<AdbcDriver> mockDriver = new Mock<AdbcDriver>();
            mockDriver.SetupSequence(x => x.Open(It.IsAny<IReadOnlyDictionary<string, string>>()))
                .Returns(mockDatabase1.Object)
                .Returns(mockDatabase2.Object);

            Dictionary<string, string> parameters = new Dictionary<string, string> { ["uri"] = "test" };
            AdbcClient.AdbcConnection connection = new AdbcClient.AdbcConnection(mockDriver.Object, parameters, new Dictionary<string, string>());

            connection.Open();
            connection.Close();

            Assert.Equal(ConnectionState.Closed, connection.State);
            mockConnection1.Verify(x => x.Dispose(), Times.Once);
            mockDatabase1.Verify(x => x.Dispose(), Times.Once);

            connection.Open();
            connection.Dispose();

            Assert.Equal(ConnectionState.Closed, connection.State);
            mockConnection2.Verify(x => x.Dispose(), Times.Once);
            mockDatabase2.Verify(x => x.Dispose(), Times.Once);
            mockDriver.Verify(x => x.Dispose(), Times.Never);
        }

        [Fact]
        public void OpenDisposesDatabaseWhenConnectThrows()
        {
            (Mock<AdbcDriver> mockDriver, Mock<AdbcDatabase> mockDatabase, _, AdbcClient.AdbcConnection connection) =
                CreateMockConnection();
            mockDatabase.Setup(x => x.Connect(It.IsAny<IReadOnlyDictionary<string, string>?>()))
                .Throws<InvalidOperationException>();

            using (connection)
            {
                Assert.Throws<InvalidOperationException>(() => connection.Open());
                Assert.Equal(ConnectionState.Closed, connection.State);
            }

            mockDatabase.Verify(x => x.Dispose(), Times.Once);
            mockDriver.Verify(x => x.Dispose(), Times.Never);
        }

        [Fact]
        public void OpenPreservesConnectExceptionWhenDatabaseDisposeThrows()
        {
            (Mock<AdbcDriver> mockDriver, Mock<AdbcDatabase> mockDatabase, _, AdbcClient.AdbcConnection connection) =
                CreateMockConnection();
            mockDatabase.Setup(x => x.Connect(It.IsAny<IReadOnlyDictionary<string, string>?>()))
                .Throws(new AdbcException("connect failed", AdbcStatusCode.Unauthenticated));
            mockDatabase.Setup(x => x.Dispose())
                .Throws(new AdbcException("dispose failed", AdbcStatusCode.InternalError));

            using (connection)
            {
                AdbcException exception = Assert.Throws<AdbcException>(() => connection.Open());
                Assert.Equal("connect failed", exception.Message);
                Assert.Equal(AdbcStatusCode.Unauthenticated, exception.Status);
                Assert.Equal(ConnectionState.Closed, connection.State);
            }

            mockDatabase.Verify(x => x.Dispose(), Times.Once);
            mockDriver.Verify(x => x.Dispose(), Times.Never);
        }

        [Fact]
        public void DisposeDisposesDatabaseWhenConnectionDisposeThrows()
        {
            (Mock<AdbcDriver> mockDriver, Mock<AdbcDatabase> mockDatabase, Mock<Adbc.AdbcConnection> mockConnection, AdbcClient.AdbcConnection connection) =
                CreateMockConnection();
            mockConnection.Setup(x => x.Dispose()).Throws<InvalidOperationException>();

            connection.Open();

            Assert.Throws<InvalidOperationException>(() => connection.Dispose());
            Assert.Equal(ConnectionState.Closed, connection.State);
            mockConnection.Verify(x => x.Dispose(), Times.Once);
            mockDatabase.Verify(x => x.Dispose(), Times.Once);
            mockDriver.Verify(x => x.Dispose(), Times.Never);
        }

        [Fact]
        public void DisposePreservesConnectionDisposeExceptionWhenDatabaseDisposeThrows()
        {
            (Mock<AdbcDriver> mockDriver, Mock<AdbcDatabase> mockDatabase, Mock<Adbc.AdbcConnection> mockConnection, AdbcClient.AdbcConnection connection) =
                CreateMockConnection();
            mockConnection.Setup(x => x.Dispose())
                .Throws(new AdbcException("connection dispose failed", AdbcStatusCode.IOError));
            mockDatabase.Setup(x => x.Dispose())
                .Throws(new AdbcException("database dispose failed", AdbcStatusCode.InternalError));

            connection.Open();

            AdbcException exception = Assert.Throws<AdbcException>(() => connection.Dispose());
            Assert.Equal("connection dispose failed", exception.Message);
            Assert.Equal(AdbcStatusCode.IOError, exception.Status);
            Assert.Equal(ConnectionState.Closed, connection.State);
            mockConnection.Verify(x => x.Dispose(), Times.Once);
            mockDatabase.Verify(x => x.Dispose(), Times.Once);
            mockDriver.Verify(x => x.Dispose(), Times.Never);
        }

        [Fact]
        public void DisposeRollsBackActiveTransactionAndDisposesResources()
        {
            (Mock<AdbcDriver> mockDriver, Mock<AdbcDatabase> mockDatabase, Mock<Adbc.AdbcConnection> mockConnection, AdbcClient.AdbcConnection connection) =
                CreateMockConnection();

            connection.Open();
            using (DbTransaction transaction = connection.BeginTransaction())
            {
                connection.Dispose();
            }

            Assert.Equal(ConnectionState.Closed, connection.State);
            mockConnection.Verify(x => x.Rollback(), Times.Once);
            mockConnection.Verify(x => x.Dispose(), Times.Once);
            mockDatabase.Verify(x => x.Dispose(), Times.Once);
            mockDriver.Verify(x => x.Dispose(), Times.Never);
        }

        [Fact]
        public void ClosePreservesRollbackExceptionWhenCleanupThrows()
        {
            (Mock<AdbcDriver> mockDriver, Mock<AdbcDatabase> mockDatabase, Mock<Adbc.AdbcConnection> mockConnection, AdbcClient.AdbcConnection connection) =
                CreateMockConnection();
            mockConnection.Setup(x => x.Rollback())
                .Throws(new AdbcException("rollback failed", AdbcStatusCode.InvalidState));
            mockConnection.Setup(x => x.Dispose())
                .Throws(new AdbcException("connection dispose failed", AdbcStatusCode.IOError));
            mockDatabase.Setup(x => x.Dispose())
                .Throws(new AdbcException("database dispose failed", AdbcStatusCode.InternalError));

            connection.Open();
            using (DbTransaction transaction = connection.BeginTransaction())
            {
                AdbcException exception = Assert.Throws<AdbcException>(() => connection.Close());
                Assert.Equal("rollback failed", exception.Message);
                Assert.Equal(AdbcStatusCode.InvalidState, exception.Status);
            }

            Assert.Equal(ConnectionState.Closed, connection.State);
            mockConnection.Verify(x => x.Rollback(), Times.Once);
            mockConnection.Verify(x => x.Dispose(), Times.Once);
            mockDatabase.Verify(x => x.Dispose(), Times.Once);
            mockDriver.Verify(x => x.Dispose(), Times.Never);
        }

        [Fact]
        public void DisposeSuppressesRollbackExceptionAndDisposesResources()
        {
            (Mock<AdbcDriver> mockDriver, Mock<AdbcDatabase> mockDatabase, Mock<Adbc.AdbcConnection> mockConnection, AdbcClient.AdbcConnection connection) =
                CreateMockConnection();
            mockConnection.Setup(x => x.Rollback())
                .Throws(new AdbcException("rollback failed", AdbcStatusCode.InvalidState));

            connection.Open();
            using (DbTransaction transaction = connection.BeginTransaction())
            {
                connection.Dispose();
            }

            Assert.Equal(ConnectionState.Closed, connection.State);
            mockConnection.Verify(x => x.Rollback(), Times.Once);
            mockConnection.Verify(x => x.Dispose(), Times.Once);
            mockDatabase.Verify(x => x.Dispose(), Times.Once);
            mockDriver.Verify(x => x.Dispose(), Times.Never);
        }

        [Fact]
        public void DisposeDoesNotDisposeExternallyProvidedDatabase()
        {
            Mock<Adbc.AdbcConnection> mockConnection = new Mock<Adbc.AdbcConnection>();
            Mock<AdbcDatabase> mockDatabase = new Mock<AdbcDatabase>();
            Mock<AdbcDriver> mockDriver = new Mock<AdbcDriver>();

            AdbcClient.AdbcConnection connection = new AdbcClient.AdbcConnection(
                mockDriver.Object,
                mockDatabase.Object,
                mockConnection.Object);

            connection.Dispose();

            Assert.Equal(ConnectionState.Closed, connection.State);
            mockConnection.Verify(x => x.Dispose(), Times.Once);
            mockDatabase.Verify(x => x.Dispose(), Times.Never);
            mockDriver.Verify(x => x.Dispose(), Times.Never);
        }
    }

    internal class ConnectionStringExample
    {
        public ConnectionStringExample(
            string connectionString,
            DecimalBehavior decimalBehavior,
            StructBehavior structBehavior,
            string connectionTimeoutPropertyName,
            int connectionTimeout,
            string commandTimeoutPropertyName,
            int commandTimeout)
        {
            ConnectionString = connectionString;
            ExpectedDecimalBehavior = decimalBehavior;
            ExpectedStructBehavior = structBehavior;
            ConnectionTimeoutProperty = connectionTimeoutPropertyName;
            ConnectionTimeout = connectionTimeout;
            CommandTimeoutProperty = commandTimeoutPropertyName;
            CommandTimeout = commandTimeout;
        }

        public string ConnectionString { get; }

        public string ConnectionTimeoutProperty { get; }

        public int ConnectionTimeout { get; }

        public DecimalBehavior ExpectedDecimalBehavior { get; }

        public StructBehavior ExpectedStructBehavior { get; }

        public string CommandTimeoutProperty { get; }

        public int CommandTimeout { get; }
    }

    /// <summary>
    /// Collection of <see cref="ConnectionStringExample"/> for testing statement timeouts."/>
    /// </summary>
    internal class ConnectionParsingTestData : TheoryData<ConnectionStringExample>
    {
        public ConnectionParsingTestData()
        {
            int defaultDbConnectionTimeout = 15;

            Add(new("StructBehavior=JsonString", default, StructBehavior.JsonString, "", defaultDbConnectionTimeout, "", 30));
            Add(new("StructBehavior=JsonString;AdbcCommandTimeout=(adbc.apache.statement.query_timeout_s,45,s)", default, StructBehavior.JsonString, "", defaultDbConnectionTimeout, "adbc.apache.statement.query_timeout_s", 45));
            Add(new("StructBehavior=JsonString;DecimalBehavior=OverflowDecimalAsString;AdbcConnectionTimeout=(adbc.spark.connect_timeout_ms,90,s);AdbcCommandTimeout=(adbc.apache.statement.query_timeout_s,45,s)", DecimalBehavior.OverflowDecimalAsString, StructBehavior.JsonString, "adbc.spark.connect_timeout_ms", 90, "adbc.apache.statement.query_timeout_s", 45));
        }
    }

    class MockArrayStream : IArrowArrayStream
    {
        private readonly List<RecordBatch> recordBatches;
        private readonly Schema schema;

        // start at -1 to use the count the number of calls as the index
        private int calls = -1;

        /// <summary>
        /// Initializes the TestArrayStream.
        /// </summary>
        /// <param name="schema">
        /// The Arrow schema.
        /// </param>
        /// <param name="recordBatches">
        /// A list of record batches.
        /// </param>
        public MockArrayStream(Schema schema, List<RecordBatch> recordBatches)
        {
            this.schema = schema;
            this.recordBatches = recordBatches;
        }

        public Schema Schema => this.schema;

        public void Dispose() { }

        /// <summary>
        /// Moves through the list of record batches.
        /// </summary>
        /// <param name="cancellationToken">
        /// Optional cancellation token.
        /// </param>
        public ValueTask<RecordBatch> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
        {
            calls++;

            if (calls >= this.recordBatches.Count)
                return new ValueTask<RecordBatch>();
            else
                return new ValueTask<RecordBatch>(this.recordBatches[calls]);
        }
    }

    /// <summary>
    /// An <see cref="IArrowArrayStream"/> that suspends before producing a batch, and can
    /// fail on a chosen fetch.
    /// </summary>
    class AsyncArrayStream : IArrowArrayStream
    {
        private readonly List<RecordBatch> recordBatches;
        private readonly Schema schema;
        private readonly int throwAtCall;

        // start at -1 to use the count of calls as the index
        private int calls = -1;

        public AsyncArrayStream(Schema schema, List<RecordBatch> recordBatches, int throwAtCall)
        {
            this.schema = schema;
            this.recordBatches = recordBatches;
            this.throwAtCall = throwAtCall;
        }

        public Schema Schema => this.schema;

        public CancellationToken LastToken { get; private set; }

        public void Dispose() { }

        public async ValueTask<RecordBatch> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
        {
            this.LastToken = cancellationToken;

            // Yield captures the ambient SynchronizationContext, matching FlightSqlResult.
            await Task.Yield();

            cancellationToken.ThrowIfCancellationRequested();

            this.calls++;

            if (this.throwAtCall >= 0 && this.calls >= this.throwAtCall)
                throw new InvalidOperationException("stream failed mid-read");

            return this.calls < this.recordBatches.Count ? this.recordBatches[this.calls] : null!;
        }
    }

    /// <summary>
    /// A single-threaded <see cref="SynchronizationContext"/> with a message pump, as WPF,
    /// WinForms and classic ASP.NET install. Continuations run only when the owning thread
    /// returns to the pump.
    /// </summary>
    class PumpingSynchronizationContext : SynchronizationContext
    {
        private readonly BlockingCollection<KeyValuePair<SendOrPostCallback, object?>> queue =
            new BlockingCollection<KeyValuePair<SendOrPostCallback, object?>>();

        public override void Post(SendOrPostCallback d, object? state)
        {
            try
            {
                this.queue.Add(new KeyValuePair<SendOrPostCallback, object?>(d, state));
            }
            catch (InvalidOperationException)
            {
                // the pump has already been completed
            }
        }

        public override void Send(SendOrPostCallback d, object? state) => d(state);

        public void Pump()
        {
            foreach (KeyValuePair<SendOrPostCallback, object?> item in this.queue.GetConsumingEnumerable())
            {
                item.Key(item.Value);
            }
        }

        public void Complete() => this.queue.CompleteAdding();
    }

    /// <summary>
    /// Builds an <see cref="AdbcCommand"/> over a mocked statement and an
    /// <see cref="AsyncArrayStream"/>.
    /// </summary>
    class AsyncReaderFixture
    {
        private AsyncReaderFixture(AdbcCommand command, Mock<AdbcStatement> statement, AsyncArrayStream stream)
        {
            Command = command;
            Statement = statement;
            Stream = stream;
        }

        public AdbcCommand Command { get; }

        public Mock<AdbcStatement> Statement { get; }

        public AsyncArrayStream Stream { get; }

        /// <param name="syncOnlyDriver">
        /// Stub <see cref="AdbcStatement.ExecuteQuery"/> only, leaving the base
        /// <see cref="AdbcStatement.ExecuteQueryAsync(CancellationToken)"/> to supply the result.
        /// </param>
        public static AsyncReaderFixture Create(
            int batchCount,
            int rowsPerBatch,
            int throwAtCall = -1,
            bool syncOnlyDriver = false)
        {
            List<Field> fields = new List<Field>() { new Field("n", Int32Type.Default, true) };
            Schema schema = new Schema(fields, new List<KeyValuePair<string, string>>());

            List<RecordBatch> batches = new List<RecordBatch>();

            for (int batch = 0; batch < batchCount; batch++)
            {
                Int32Array.Builder builder = new Int32Array.Builder();

                for (int row = 0; row < rowsPerBatch; row++)
                {
                    builder.Append((batch * rowsPerBatch) + row);
                }

                Int32Array array = builder.Build();
                batches.Add(new RecordBatch(schema, new List<IArrowArray>() { array }, array.Length));
            }

            AsyncArrayStream stream = new AsyncArrayStream(schema, batches, throwAtCall);
            QueryResult queryResult = new QueryResult(batchCount * rowsPerBatch, stream);

            Mock<AdbcStatement> mockStatement = new Mock<AdbcStatement>();

            if (syncOnlyDriver)
            {
                mockStatement.CallBase = true;
                mockStatement.Setup(x => x.ExecuteQuery()).Returns(queryResult);
            }
            else
            {
                mockStatement.Setup(x => x.ExecuteQueryAsync(It.IsAny<CancellationToken>())).Returns(new ValueTask<QueryResult>(queryResult));
            }

            AdbcClient.AdbcConnection connection = new AdbcClient.AdbcConnection();
            AdbcCommand command = new AdbcCommand(mockStatement.Object, connection);

            return new AsyncReaderFixture(command, mockStatement, stream);
        }
    }
}
