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

package flightsql

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-adbc/go/adbc/validation"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

func TestImplicitCloseContextBounds(t *testing.T) {
	t.Run("BackgroundGetsDefaultDeadline", func(t *testing.T) {
		s := &statement{}
		before := time.Now()
		ctx, cancel := s.implicitCloseContext(context.Background())
		defer cancel()

		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		remaining := time.Until(deadline)
		require.Greater(t, remaining, time.Duration(0))
		require.LessOrEqual(t, deadline, before.Add(defaultImplicitCloseTimeout+time.Second))
	})

	t.Run("CancelledCallerGetsBoundedDetachedContext", func(t *testing.T) {
		type key struct{}
		parent, parentCancel := context.WithCancel(context.WithValue(context.Background(), key{}, "preserved"))
		parentCancel()

		s := &statement{}
		ctx, cancel := s.implicitCloseContext(parent)
		defer cancel()

		require.NoError(t, ctx.Err())
		require.Equal(t, "preserved", ctx.Value(key{}))
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.Greater(t, time.Until(deadline), time.Duration(0))
		require.LessOrEqual(t, time.Until(deadline), defaultImplicitCloseTimeout+time.Second)
	})

	t.Run("ActiveCallerCancellationAndShorterDeadlinePropagate", func(t *testing.T) {
		parent, parentCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer parentCancel()

		s := &statement{}
		ctx, cancel := s.implicitCloseContext(parent)
		defer cancel()

		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.LessOrEqual(t, time.Until(deadline), 250*time.Millisecond)

		parentCancel()
		require.ErrorIs(t, ctx.Err(), context.Canceled)
	})

	t.Run("ConfiguredUpdateTimeoutOverridesDefault", func(t *testing.T) {
		s := &statement{timeouts: timeoutOption{updateTimeout: 150 * time.Millisecond}}
		ctx, cancel := s.implicitCloseContext(context.Background())
		defer cancel()

		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.LessOrEqual(t, time.Until(deadline), 200*time.Millisecond)
	})
}

type blockingCloseServer struct {
	flightsql.BaseServer
	closeCalled atomic.Bool
}

func (srv *blockingCloseServer) CreatePreparedStatement(_ context.Context, _ flightsql.ActionCreatePreparedStatementRequest) (flightsql.ActionCreatePreparedStatementResult, error) {
	return flightsql.ActionCreatePreparedStatementResult{Handle: []byte("h1")}, nil
}

func (srv *blockingCloseServer) DoPutPreparedStatementQuery(ctx context.Context, _ flightsql.PreparedStatementQuery, _ flight.MessageReader, _ flight.MetadataWriter) ([]byte, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (srv *blockingCloseServer) ClosePreparedStatement(ctx context.Context, _ flightsql.ActionClosePreparedStatementRequest) error {
	srv.closeCalled.Store(true)
	<-ctx.Done()
	return ctx.Err()
}

func TestCancelledQueryCloseBoundedByDefaultTimeout(t *testing.T) {
	origTimeout := defaultImplicitCloseTimeout
	defaultImplicitCloseTimeout = 100 * time.Millisecond
	t.Cleanup(func() {
		defaultImplicitCloseTimeout = origTimeout
	})

	srv := &blockingCloseServer{}
	flightSrv := flight.NewServerWithMiddleware(nil)
	flightSrv.RegisterFlightService(flightsql.NewFlightServer(srv))
	require.NoError(t, flightSrv.Init("localhost:0"))
	go func() { _ = flightSrv.Serve() }()
	t.Cleanup(flightSrv.Shutdown)

	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)

	db, err := NewDriver(alloc).NewDatabase(map[string]string{
		adbc.OptionKeyURI: "grpc+tcp://" + flightSrv.Addr().String(),
	})
	require.NoError(t, err)
	defer validation.CheckedClose(t, db)

	cnxn, err := db.Open(context.Background())
	require.NoError(t, err)
	defer validation.CheckedClose(t, cnxn)

	stmt, err := cnxn.NewStatement()
	require.NoError(t, err)
	defer validation.CheckedClose(t, stmt)

	schema := arrow.NewSchema([]arrow.Field{{Name: "a", Type: arrow.PrimitiveTypes.Int64}}, nil)
	bldr := array.NewRecordBuilder(alloc, schema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
	batch := bldr.NewRecordBatch()

	require.NoError(t, stmt.SetSqlQuery("SELECT ?"))
	require.NoError(t, stmt.Bind(context.Background(), batch))
	batch.Release()

	// OptionTimeoutUpdate is intentionally unset so implicitCloseContext enforces the bound.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, _, err = stmt.ExecuteQuery(ctx)
	elapsed := time.Since(start)

	var adbcErr adbc.Error
	require.ErrorAs(t, err, &adbcErr)
	require.Equal(t, adbc.StatusTimeout, adbcErr.Code)
	require.True(t, srv.closeCalled.Load())
	require.Less(t, elapsed, 2*time.Second)
	alloc.AssertSize(t, 0)
}
