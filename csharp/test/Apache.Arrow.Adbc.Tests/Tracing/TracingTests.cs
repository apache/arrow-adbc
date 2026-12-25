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
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow.Adbc.Tracing;
using Apache.Arrow.Ipc;
using OpenTelemetry;
using OpenTelemetry.Trace;
using Xunit;
using Xunit.Abstractions;

namespace Apache.Arrow.Adbc.Testing.Tracing
{
    public class TracingTests(ITestOutputHelper? outputHelper) : IDisposable
    {
        private const string SourceTagName = "sourceTagName";
        private const string SourceTagValue = "sourceTagValue";
        private const string TraceParent = "00-3236da27af79882bd317c4d1c3776982-a3cc9bd52ccd58e6-01";

        private readonly ITestOutputHelper? _outputHelper = outputHelper;
        private bool _disposed;

        [Fact]
        internal void CanStartActivity()
        {
            string activitySourceName = NewName();
            Queue<Activity> exportedActivities = new();
            using TracerProvider provider = Sdk.CreateTracerProviderBuilder()
                .AddSource(activitySourceName)
                .AddTestActivityQueueExporter(exportedActivities)
                .Build();

            var testClass = new TraceProducer(activitySourceName);
            testClass.MethodWithNoInstrumentation();
            Assert.Empty(exportedActivities);

            testClass.MethodWithActivity();
            Assert.True(exportedActivities.Count > 0);
            long currLength = exportedActivities.Count;

            testClass.MethodWithNoInstrumentation();
            Assert.Equal(currLength, exportedActivities.Count);

            int lineCount = 0;
            foreach (Activity exportedActivity in exportedActivities)
            {
                lineCount++;
                Assert.NotNull(exportedActivity);
                Assert.Contains(nameof(TraceProducer.MethodWithActivity), exportedActivity.OperationName);
                Assert.DoesNotContain(nameof(TraceProducer.MethodWithNoInstrumentation), exportedActivity.OperationName);
            }
            Assert.Equal(1, lineCount);
        }

        [Fact]
        internal void CanAddEvent()
        {
            string activitySourceName = NewName();
            Queue<Activity> exportedActivities = new();
            using TracerProvider provider = Sdk.CreateTracerProviderBuilder()
                .AddSource(activitySourceName)
                .AddTestActivityQueueExporter(exportedActivities)
                .Build();

            var testClass = new TraceProducer(activitySourceName);
            testClass.MethodWithNoInstrumentation();
            Assert.Empty(exportedActivities);

            string eventName = NewName();
            testClass.MethodWithEvent(eventName);
            Assert.True(exportedActivities.Count > 0);
            long currLength = exportedActivities.Count;

            testClass.MethodWithNoInstrumentation();
            Assert.Equal(currLength, exportedActivities.Count);

            int lineCount = 0;
            foreach (Activity exportedActivity in exportedActivities)
            {
                lineCount++;
                Assert.NotNull(exportedActivity);
                Assert.Contains(nameof(TraceProducer.MethodWithEvent), exportedActivity.OperationName);
                Assert.DoesNotContain(nameof(TraceProducer.MethodWithNoInstrumentation), exportedActivity.OperationName);
                Assert.Contains(eventName, exportedActivity.Events.FirstOrDefault().Name);
            }

        }

        [Fact]
        internal void CanAddActivityWithDepth()
        {
            string activitySourceName = NewName();
            Queue<Activity> exportedActivities = new();
            using TracerProvider provider = Sdk.CreateTracerProviderBuilder()
                .AddSource(activitySourceName)
                .AddTestActivityQueueExporter(exportedActivities)
                .Build();

            var testClass = new TraceProducer(activitySourceName);
            const int recurseCount = 5;
            testClass.MethodWithActivityRecursive(nameof(TraceProducer.MethodWithActivityRecursive), recurseCount);

            int lineCount = 0;
            foreach (Activity exportedActivity in exportedActivities)
            {
                lineCount++;
                Assert.NotNull(exportedActivity);
                Assert.Contains(nameof(TraceProducer.MethodWithActivityRecursive), exportedActivity.OperationName);
                Assert.DoesNotContain(nameof(TraceProducer.MethodWithNoInstrumentation), exportedActivity.OperationName);
                Assert.NotNull(exportedActivity);
            }
            Assert.Equal(recurseCount, lineCount);
        }

        [Fact]
        internal void CanAddTraceParent()
        {
            string activitySourceName = NewName();
            Queue<Activity> exportedActivities = new();
            using TracerProvider provider1 = Sdk.CreateTracerProviderBuilder()
                .AddSource(activitySourceName)
                .AddTestActivityQueueExporter(exportedActivities)
                .Build();

            var testClass = new TraceProducer(activitySourceName);
            testClass.MethodWithNoInstrumentation();
            Assert.Empty(exportedActivities);

            const string eventNameWithParent = "eventNameWithParent";
            const string eventNameWithoutParent = "eventNameWithoutParent";
            testClass.MethodWithActivity(eventNameWithoutParent);
            Assert.True(exportedActivities.Count > 0);

            const int withParentCountExpected = 10;
            for (int i = 0; i < withParentCountExpected; i++)
            {
                testClass.MethodWithActivity(eventNameWithParent, TraceParent);
            }

            testClass.MethodWithActivity(eventNameWithoutParent);
            Assert.True(exportedActivities.Count > 0);

            int lineCount = 0;
            int withParentCount = 0;
            int withoutParentCount = 0;
            foreach (Activity exportedActivity in exportedActivities)
            {
                lineCount++;
                Assert.NotNull(exportedActivity);
                if (exportedActivity.OperationName.Contains(eventNameWithoutParent))
                {
                    withoutParentCount++;
                    Assert.Null(exportedActivity.ParentId);
                }
                else if (exportedActivity.OperationName.Contains(eventNameWithParent))
                {
                    withParentCount++;
                    Assert.Equal(TraceParent, exportedActivity.ParentId);
                }
            }
            Assert.Equal(2, withoutParentCount);
            Assert.Equal(withParentCountExpected, withParentCount);
        }

        [Fact]
        internal void CanListenAndFilterActivitySourceTagsUsingActivityTrace()
        {
            string activitySourceName = NewName();
            Queue<Activity> exportedActivities = new();
            using (ActivityListener activityListener = new()
            {
                ShouldListenTo = source =>
                {
                    return source.Name == activitySourceName
                        && source.Tags?.Any(t => t.Key == SourceTagName && t.Value?.Equals(SourceTagValue) == true) == true;
                },
                Sample = (ref ActivityCreationOptions<ActivityContext> options) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = activity => exportedActivities.Enqueue(activity)
            })
            {
                ActivitySource.AddActivityListener(activityListener);

                var testClass = new TraceProducer(activitySourceName);
                testClass.MethodWithActivity();
            }
            Assert.Single(exportedActivities);
        }

        [Fact]
        internal void CanListenAndFilterActivitySourceTagsUsingTracingConnection()
        {
            string activitySourceName = NewName();
            Queue<Activity> exportedActivities = new();
            var testClass = new MyTracingConnection(new Dictionary<string, string>(), activitySourceName);
            using (ActivityListener activityListener = new()
            {
                ShouldListenTo = source =>
                {
                    return source.Name == testClass.ActivitySourceName
                        && source.Tags?.Any(t => t.Key == SourceTagName && t.Value?.Equals(SourceTagValue) == true) == true;
                },
                Sample = (ref ActivityCreationOptions<ActivityContext> options) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = activity => exportedActivities.Enqueue(activity)
            })
            {
                ActivitySource.AddActivityListener(activityListener);

                testClass.MethodWithActivity();
            }
            Assert.Single(exportedActivities);
        }

        [Fact]
        internal async Task CanDetectInvalidAsyncCall()
        {
            string activitySourceName = NewName();
            Queue<Activity> exportedActivities = new();
            var testClass = new MyTracingConnection(new Dictionary<string, string>(), activitySourceName);
            using (ActivityListener activityListener = new()
            {
                ShouldListenTo = source =>
                {
                    return source.Name == testClass.ActivitySourceName
                        && source.Tags?.Any(t => t.Key == SourceTagName && t.Value?.Equals(SourceTagValue) == true) == true;
                },
                Sample = (ref ActivityCreationOptions<ActivityContext> options) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = activity => exportedActivities.Enqueue(activity)
            })
            {
                ActivitySource.AddActivityListener(activityListener);
                await Assert.ThrowsAnyAsync<InvalidOperationException>(testClass.MethodWithInvalidAsyncTraceActivity1);
                await Assert.ThrowsAnyAsync<InvalidOperationException>(testClass.MethodWithInvalidAsyncTraceActivity2);
                await Assert.ThrowsAnyAsync<InvalidOperationException>(async () => await testClass.MethodWithInvalidAsyncTraceActivity3());
                await Assert.ThrowsAnyAsync<InvalidOperationException>(async () => await testClass.MethodWithInvalidAsyncTraceActivity4());
                await Assert.ThrowsAnyAsync<InvalidOperationException>(testClass.MethodWithInvalidAsyncTraceActivity5);
            }
        }

        [Fact]
        internal void CanSetTraceParentOnStatement()
        {
            string activitySourceName = NewName();
            Queue<Activity> exportedActivities = new();
            using TracerProvider provider = Sdk.CreateTracerProviderBuilder()
                .AddSource(activitySourceName)
                .AddTestActivityQueueExporter(exportedActivities)
                .Build();

            // Create a connection with a connection-level trace parent
            const string connectionTraceParent = "00-11111111111111111111111111111111-2222222222222222-01";
            var connection = new MyTracingConnection(
                new Dictionary<string, string> { { AdbcOptions.Telemetry.TraceParent, connectionTraceParent } },
                activitySourceName);

            // Create a statement and verify it uses the connection's trace parent
            var statement = new MyTracingStatement(connection);
            Assert.Equal(connectionTraceParent, ((IActivityTracer)statement).TraceParent);

            // Test 1: Execute with connection's trace parent
            string eventName1 = NewName();
            statement.MethodWithActivity(eventName1);
            Assert.Single(exportedActivities);
            Activity activity1 = exportedActivities.First();
            Assert.Equal(connectionTraceParent, activity1.ParentId);

            // Test 2: Set statement-specific trace parent
            exportedActivities.Clear();
            const string statementTraceParent = "00-33333333333333333333333333333333-4444444444444444-01";
            statement.SetOption(AdbcOptions.Telemetry.TraceParent, statementTraceParent);
            Assert.Equal(statementTraceParent, ((IActivityTracer)statement).TraceParent);

            string eventName2 = NewName();
            statement.MethodWithActivity(eventName2);
            Assert.Single(exportedActivities);
            Activity activity2 = exportedActivities.First();
            Assert.Equal(statementTraceParent, activity2.ParentId);

            // Test 3: Set trace parent to null (should fall back to connection's trace parent)
            exportedActivities.Clear();
            statement.SetOption(AdbcOptions.Telemetry.TraceParent, null);
            Assert.Equal(connectionTraceParent, ((IActivityTracer)statement).TraceParent);

            string eventName3 = NewName();
            statement.MethodWithActivity(eventName3);
            Assert.Single(exportedActivities);
            Activity activity3 = exportedActivities.First();
            Assert.Equal(connectionTraceParent, activity3.ParentId);
        }

        [Fact]
        internal void TraceActivityAsyncDoesNotDeadlockUnderBlockedSynchronizationContext()
        {
            string activitySourceName = NewName();
            Queue<Activity> exportedActivities = new();
            using TracerProvider provider = Sdk.CreateTracerProviderBuilder()
                .AddSource(activitySourceName)
                .AddTestActivityQueueExporter(exportedActivities)
                .Build();

            using ActivityTrace trace = new(activitySourceName);

            RunOnBlockedSynchronizationContext(tcs => trace.TraceActivityAsync(
                async _ => { await tcs.Task.ConfigureAwait(false); },
                "instance-void"));
            int instanceResult = RunOnBlockedSynchronizationContext(tcs => trace.TraceActivityAsync(
                async _ =>
                {
                    await tcs.Task.ConfigureAwait(false);
                    return 42;
                },
                "instance-result"));
            Assert.Equal(42, instanceResult);

            RunOnBlockedSynchronizationContext(tcs => ActivityTrace.TraceActivityAsync(
                trace.ActivitySource,
                async _ => { await tcs.Task.ConfigureAwait(false); },
                "static-void"));
            int staticResult = RunOnBlockedSynchronizationContext(tcs => ActivityTrace.TraceActivityAsync(
                trace.ActivitySource,
                async _ =>
                {
                    await tcs.Task.ConfigureAwait(false);
                    return 99;
                },
                "static-result"));
            Assert.Equal(99, staticResult);

            Assert.Equal(
                ["instance-void", "instance-result", "static-void", "static-result"],
                exportedActivities.Select(activity => activity.OperationName).ToArray());
            Assert.All(exportedActivities, activity => Assert.Equal(ActivityStatusCode.Ok, activity.Status));
        }

        [Fact]
        internal void TraceActivityAsyncFaultedDoesNotDeadlockUnderBlockedSynchronizationContext()
        {
            string activitySourceName = NewName();
            Queue<Activity> exportedActivities = new();
            using TracerProvider provider = Sdk.CreateTracerProviderBuilder()
                .AddSource(activitySourceName)
                .AddTestActivityQueueExporter(exportedActivities)
                .Build();

            using ActivityTrace trace = new(activitySourceName);
            InvalidOperationException expected = new("boom");

            AggregateException ex = Assert.Throws<AggregateException>(() =>
                RunOnBlockedSynchronizationContext(
                    tcs => trace.TraceActivityAsync(
                        async _ => { await tcs.Task.ConfigureAwait(false); },
                        "instance-fault"),
                    tcs => tcs.SetException(expected)));
            Assert.Same(expected, ex.InnerException);

            Activity exported = Assert.Single(exportedActivities);
            Assert.Equal("instance-fault", exported.OperationName);
            Assert.Equal(ActivityStatusCode.Error, exported.Status);
            Assert.Contains(exported.Events, activityEvent => activityEvent.Name == "exception");
        }

        private static T RunOnBlockedSynchronizationContext<T>(
            Func<TaskCompletionSource<bool>, Task<T>> invoke,
            Action<TaskCompletionSource<bool>>? complete = null)
        {
            Task<T>? task = null;
            Func<TaskCompletionSource<bool>, Task> run = tcs => task = invoke(tcs);
            RunOnBlockedSynchronizationContext(run, complete);
            return task!.GetAwaiter().GetResult();
        }

        private static void RunOnBlockedSynchronizationContext(
            Func<TaskCompletionSource<bool>, Task> invoke,
            Action<TaskCompletionSource<bool>>? complete = null)
        {
            BlockedSynchronizationContext syncContext = new();
            TaskCompletionSource<bool> tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
            bool completed = false;
            Exception? threadException = null;

            Thread thread = new(() =>
            {
                SynchronizationContext.SetSynchronizationContext(syncContext);
                try
                {
                    Task task = invoke(tcs);
                    ThreadPool.QueueUserWorkItem(_ => (complete ?? (source => source.SetResult(true)))(tcs));
                    completed = task.Wait(TimeSpan.FromSeconds(30));
                }
                catch (Exception ex)
                {
                    threadException = ex;
                }
            });

            thread.Start();
            thread.Join();

            Assert.True(syncContext.PostCount == 0, "The continuation was posted to the blocked caller's SynchronizationContext.");

            if (threadException == null)
            {
                Assert.True(completed, "The task did not complete within the timeout.");
            }

            if (threadException != null)
            {
                ExceptionDispatchInfo.Capture(threadException).Throw();
            }
        }

        private sealed class BlockedSynchronizationContext : SynchronizationContext
        {
            private int _postCount;

            public int PostCount => Volatile.Read(ref _postCount);

            public override void Post(SendOrPostCallback d, object? state)
            {
                Interlocked.Increment(ref _postCount);
            }
        }

        internal static string NewName() => Guid.NewGuid().ToString().Replace("-", "").ToLower();

        protected virtual void Dispose(bool disposing)
        {
            if (!_disposed)
            {
                if (disposing)
                {
                }
                _disposed = true;
            }
        }

        public void Dispose()
        {
            // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
            Dispose(disposing: true);
            GC.SuppressFinalize(this);
        }

        private class TraceProducer : IDisposable
        {
            private readonly ActivityTrace _trace;
            private bool _isDisposed;

            internal TraceProducer(string? activitySourceName = default, string? traceParent = default)
            {
                IEnumerable<KeyValuePair<string, object?>>? tags = [new(SourceTagName, SourceTagValue)];
                _trace = new ActivityTrace(activitySourceName, traceParent: traceParent, tags: tags);
            }

            internal void MethodWithNoInstrumentation()
            {

            }

            internal void MethodWithActivity()
            {
                _trace.TraceActivity("MethodWithActivity", _ => { }, exceptionHasPii: true);
            }

            internal void MethodWithActivity(string activityName, string? traceParent = default)
            {
                _trace.TraceActivity(activityName, activity => { }, traceParent: traceParent, exceptionHasPii: true);
            }

            internal void MethodWithActivityRecursive(string activityName, int recurseCount)
            {
                _trace.TraceActivity(activityName + recurseCount.ToString(), _ =>
                {
                    recurseCount--;
                    if (recurseCount > 0)
                    {
                        MethodWithActivityRecursive(activityName, recurseCount);
                    }
                }, exceptionHasPii: true);
            }

            internal void MethodWithEvent(string eventName)
            {
                _trace.TraceActivity("MethodWithEvent", (ActivityWithPii? activity) => activity?.AddEvent(eventName));
            }

            internal void MethodWithAllProperties(
                string activityName,
                string eventName,
                IReadOnlyList<KeyValuePair<string, object?>> tags,
                string traceParent)
            {
                _trace.TraceActivity(activityName, activity =>
                {
                    foreach (KeyValuePair<string, object?> tag in tags)
                    {
                        activity?.AddTag(tag.Key, tag.Value)
                            .AddBaggage(tag.Key, tag.Value?.ToString());
                    }
                    activity?.AddEvent(eventName, tags)?
                        .AddLink(traceParent, tags);
                }, traceParent: traceParent, exceptionHasPii: true);
            }

            protected virtual void Dispose(bool disposing)
            {
                if (!_isDisposed && disposing)
                {
                    _trace.Dispose();
                    _isDisposed = true;
                }
            }

            public void Dispose()
            {
                // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
                Dispose(disposing: true);
                GC.SuppressFinalize(this);
            }
        }

        private class MyTracingConnection(IReadOnlyDictionary<string, string> properties, string assemblyName) : TracingConnection(properties)
        {
            public override string AssemblyVersion => "1.0.0";
            public override string AssemblyName { get; } = assemblyName;

            public override IEnumerable<KeyValuePair<string, object?>>? GetActivitySourceTags(IReadOnlyDictionary<string, string> properties)
            {
                return [new KeyValuePair<string, object?>(SourceTagName, SourceTagValue)];
            }

            public void MethodWithActivity()
            {
                this.TraceActivity("MethodWithActivity", (ActivityWithPii? activity) =>
                {
                    activity?.AddTag("exampleTag", "exampleValue")
                        .AddBaggage("exampleBaggage", "exampleBaggageValue")
                        .AddEvent("exampleEvent", [new KeyValuePair<string, object?>("eventTag", "eventValue")])
                        .AddLink(TraceParent, [new KeyValuePair<string, object?>("linkTag", "linkValue")]);
                });
            }

            public async Task<bool> MethodWithInvalidAsyncTraceActivity1()
            {
                // This method is intended to demonstrate incorrect usage of TraceActivity with async methods.
                return await this.TraceActivity("MethodWithInvalidAsyncTraceActivity1", async (ActivityWithPii? activity) =>
                {
                    await Task.Delay(1);
                    return true;
                });
            }

            public async Task MethodWithInvalidAsyncTraceActivity2()
            {
                // This method is intended to demonstrate incorrect usage of TraceActivity with async methods.
                await this.TraceActivity("MethodWithInvalidAsyncTraceActivity2", async (ActivityWithPii? activity) =>
                {
                    await Task.Delay(1);
                    return;
                });
            }

            public async ValueTask<bool> MethodWithInvalidAsyncTraceActivity3()
            {
                // This method is intended to demonstrate incorrect usage of TraceActivity with async methods.
                return await this.TraceActivity("MethodWithInvalidAsyncTraceActivity3", async (ActivityWithPii? activity) =>
                {
                    await Task.Delay(1);
                    return true;
                });
            }

            public async ValueTask MethodWithInvalidAsyncTraceActivity4()
            {
                // This method is intended to demonstrate incorrect usage of TraceActivity with async methods.
                await this.TraceActivity("MethodWithInvalidAsyncTraceActivity4", async (ActivityWithPii? activity) =>
                {
                    await Task.Delay(1);
                    return;
                });
            }

            public async Task<bool> MethodWithInvalidAsyncTraceActivity5()
            {
                // This method is intended to demonstrate incorrect usage of TraceActivity with async methods.
                return await this.TraceActivity("MethodWithInvalidAsyncTraceActivity5", async (ActivityWithPii? activity) =>
                {
                    await Task.Delay(1);
                    return await new AwaitableBool();
                });
            }

            public class AwaitableBool
            {
                public BoolAwaiter GetAwaiter()
                {
                    return new BoolAwaiter();
                }

                public class BoolAwaiter : INotifyCompletion
                {
                    public bool IsCompleted => throw new NotImplementedException();
                    public bool GetResult()
                    {
                        throw new NotImplementedException();
                    }
                    public void OnCompleted(Action continuation)
                    {
                        throw new NotImplementedException();
                    }
                }
            }

            public override AdbcStatement CreateStatement() => throw new NotImplementedException();
            public override IArrowArrayStream GetObjects(GetObjectsDepth depth, string? catalogPattern, string? dbSchemaPattern, string? tableNamePattern, IReadOnlyList<string>? tableTypes, string? columnNamePattern) => throw new NotImplementedException();
            public override Schema GetTableSchema(string? catalog, string? dbSchema, string tableName) => throw new NotImplementedException();
            public override IArrowArrayStream GetTableTypes() => throw new NotImplementedException();
        }

        private class MyTracingStatement(TracingConnection connection) : TracingStatement(connection)
        {
            public override string AssemblyVersion => "1.0.0";
            public override string AssemblyName => "TestStatement";

            public void MethodWithActivity(string activityName)
            {
                this.TraceActivity(activityName, (ActivityWithPii? activity) =>
                {
                    activity?.AddTag("testTag", "testValue");
                });
            }

            public override void SetOption(string key, string? value)
            {
                if (key == AdbcOptions.Telemetry.TraceParent)
                {
                    SetTraceParent(string.IsNullOrWhiteSpace(value) ? null : value);
                    return;
                }
                throw AdbcException.NotImplemented($"Option '{key}' is not implemented.");
            }

            public override QueryResult ExecuteQuery() => throw new NotImplementedException();
            public override UpdateResult ExecuteUpdate() => throw new NotImplementedException();
        }

        internal class ActivityQueueExporter(Queue<Activity> exportedActivities) : BaseExporter<Activity>
        {
            private Queue<Activity> ExportedActivities { get; } = exportedActivities;

            public override ExportResult Export(in Batch<Activity> batch)
            {
                foreach (Activity activity in batch)
                {
                    ExportedActivities.Enqueue(activity);
                }
                return ExportResult.Success;
            }
        }
    }

    public static class AdbcMemoryTestExporterExtensions
    {
        public static TracerProviderBuilder AddTestActivityQueueExporter(this TracerProviderBuilder builder, Queue<Activity> queue)
        {
            return builder.AddProcessor(sp => new SimpleActivityExportProcessor(new TracingTests.ActivityQueueExporter(queue)));
        }
    }
}
