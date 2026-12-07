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

package sqldriver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseConnectStr(t *testing.T) {
	const (
		scheme   = "grpc+tcp"
		host     = "host"
		port     = 443
		dbname   = "dbname"
		username = "username"
		password = "token=="
	)

	var (
		uri = fmt.Sprintf("%s://%s:%d/%s", scheme, host, port, dbname)
	)

	dsn := strings.Join([]string{
		fmt.Sprintf("%s=%s", adbc.OptionKeyURI, uri),
		fmt.Sprintf("%s=%s", adbc.OptionKeyUsername, username),
		fmt.Sprintf("%s=%s", adbc.OptionKeyPassword, password),
		fmt.Sprintf("%s=%s", adbc.OptionKeyReadOnly, adbc.OptionValueEnabled),
	}, " ; ")

	expectOpts := map[string]string{
		adbc.OptionKeyURI:      uri,
		adbc.OptionKeyUsername: username,
		adbc.OptionKeyPassword: password,
		adbc.OptionKeyReadOnly: adbc.OptionValueEnabled,
	}

	gotOpts, err := parseConnectStr(dsn)
	if assert.NoError(t, err) {
		assert.Equal(t, expectOpts, gotOpts)
	}
}

func TestColumnTypeDatabaseTypeName(t *testing.T) {
	tests := []struct {
		typ      arrow.DataType
		typeName string
	}{
		{
			typ:      &arrow.StringType{},
			typeName: "utf8",
		},
		{
			typ:      &arrow.Date32Type{},
			typeName: "date32",
		},
		{
			typ:      &arrow.Date64Type{},
			typeName: "date64",
		},
		{
			typ:      &arrow.TimestampType{Unit: arrow.Second, TimeZone: "utc"},
			typeName: "timestamp[s, tz=utc]",
		},
		{
			typ:      &arrow.TimestampType{Unit: arrow.Millisecond},
			typeName: "timestamp[ms]",
		},
		{
			typ:      &arrow.Time32Type{Unit: arrow.Second},
			typeName: "time32[s]",
		},
		{
			typ:      &arrow.Time32Type{Unit: arrow.Microsecond},
			typeName: "time32[us]",
		},
		{
			typ:      &arrow.Time64Type{Unit: arrow.Second},
			typeName: "time64[s]",
		},
		{
			typ:      &arrow.Time64Type{Unit: arrow.Nanosecond},
			typeName: "time64[ns]",
		},
		{
			typ:      &arrow.DurationType{Unit: arrow.Nanosecond},
			typeName: "duration[ns]",
		},
		{
			typ:      &arrow.Decimal128Type{Precision: 9, Scale: 2},
			typeName: "decimal(9, 2)",
		},
		{
			typ:      &arrow.Decimal256Type{Precision: 28, Scale: 4},
			typeName: "decimal256(28, 4)",
		},
	}

	for i, test := range tests {
		t.Run(fmt.Sprintf("%d-%s", i, test.typeName), func(t *testing.T) {
			schema := arrow.NewSchema([]arrow.Field{{Type: test.typ}}, nil)
			reader, err := array.NewRecordReader(schema, nil)
			require.NoError(t, err)
			r := &rows{rdr: reader}
			assert.Equal(t, test.typeName, r.ColumnTypeDatabaseTypeName(0))
		})
	}
}

var (
	tz          = time.FixedZone("North Idaho", -int((8 * time.Hour).Seconds()))
	testTime    = time.Date(2023, time.January, 26, 15, 40, 39, 123456789, tz)
	stringField = arrow.Field{
		Name: "str",
		Type: arrow.BinaryTypes.String,
	}
	int32Field = arrow.Field{
		Name: "int",
		Type: arrow.PrimitiveTypes.Int32,
	}

	tstampSec, _   = arrow.TimestampFromTime(testTime, arrow.Second)
	tstampMilli, _ = arrow.TimestampFromTime(testTime, arrow.Millisecond)
	tstampMicro, _ = arrow.TimestampFromTime(testTime, arrow.Microsecond)
	tstampNano, _  = arrow.TimestampFromTime(testTime, arrow.Nanosecond)
)

func TestNextRowTypes(t *testing.T) {
	tests := []struct {
		arrowType      arrow.DataType
		arrowValueFunc func(*testing.T, array.Builder)
		golangValue    any
	}{
		{
			arrowType: &arrow.StringType{},
			arrowValueFunc: func(t *testing.T, b array.Builder) {
				t.Helper()
				b.(*array.StringBuilder).Append("my-string")
			},
			golangValue: "my-string",
		},
		{
			arrowType: &arrow.Date32Type{},
			arrowValueFunc: func(t *testing.T, b array.Builder) {
				t.Helper()
				b.(*array.Date32Builder).Append(arrow.Date32FromTime(testTime))
			},
			golangValue: testTime.UTC().Truncate(24 * time.Hour),
		},
		{
			arrowType: &arrow.Date64Type{},
			arrowValueFunc: func(t *testing.T, b array.Builder) {
				t.Helper()
				b.(*array.Date64Builder).Append(arrow.Date64FromTime(testTime))
			},
			golangValue: testTime.UTC().Truncate(24 * time.Hour),
		},
		{
			arrowType: &arrow.TimestampType{Unit: arrow.Second, TimeZone: "North Idaho"},
			arrowValueFunc: func(t *testing.T, b array.Builder) {
				t.Helper()
				s := testTime.Format("2006-01-02 15:04:05-07:00")
				timestamp, _, err := arrow.TimestampFromStringInLocation(s, arrow.Second, tz)
				require.NoError(t, err)
				b.(*array.TimestampBuilder).Append(timestamp)
			},
			golangValue: testTime.UTC().Truncate(time.Second),
		},
		{
			arrowType: &arrow.TimestampType{Unit: arrow.Millisecond},
			arrowValueFunc: func(t *testing.T, b array.Builder) {
				t.Helper()
				s := testTime.Format("2006-01-02 15:04:05.999-07:00")
				timestamp, _, err := arrow.TimestampFromStringInLocation(s, arrow.Millisecond, tz)
				require.NoError(t, err)
				b.(*array.TimestampBuilder).Append(timestamp)
			},
			golangValue: testTime.UTC().Truncate(time.Millisecond),
		},
		{
			arrowType: &arrow.Time32Type{Unit: arrow.Second},
			arrowValueFunc: func(t *testing.T, b array.Builder) {
				t.Helper()
				s := testTime.Format("15:04:05")
				t.Log(s)
				time32, err := arrow.Time32FromString(s, arrow.Second)
				require.NoError(t, err)
				b.(*array.Time32Builder).Append(time32)
				t.Log("end of avf")
			},
			golangValue: time.Date(1970, time.January, 1, testTime.Hour(), testTime.Minute(), testTime.Second(), 0, time.UTC),
		},
		{
			arrowType: &arrow.Time32Type{Unit: arrow.Millisecond},
			arrowValueFunc: func(t *testing.T, b array.Builder) {
				t.Helper()
				s := testTime.Format("15:04:05.999")
				time32, err := arrow.Time32FromString(s, arrow.Millisecond)
				require.NoError(t, err)
				b.(*array.Time32Builder).Append(time32)
			},
			golangValue: time.Date(1970, time.January, 1, testTime.Hour(), testTime.Minute(), testTime.Second(), testTime.Nanosecond()-testTime.Nanosecond()%int(time.Millisecond), time.UTC),
		},
		{
			arrowType: &arrow.Time64Type{Unit: arrow.Microsecond},
			arrowValueFunc: func(t *testing.T, b array.Builder) {
				t.Helper()
				s := testTime.Format("15:04:05.999999")
				time64, err := arrow.Time64FromString(s, arrow.Microsecond)
				require.NoError(t, err)
				b.(*array.Time64Builder).Append(time64)
			},
			golangValue: time.Date(1970, time.January, 1, testTime.Hour(), testTime.Minute(), testTime.Second(), testTime.Nanosecond()-testTime.Nanosecond()%int(time.Microsecond), time.UTC),
		},
		{
			arrowType: &arrow.Time64Type{Unit: arrow.Nanosecond},
			arrowValueFunc: func(t *testing.T, b array.Builder) {
				t.Helper()
				s := testTime.Format("15:04:05.999999999")
				time64, err := arrow.Time64FromString(s, arrow.Nanosecond)
				require.NoError(t, err)
				b.(*array.Time64Builder).Append(time64)
			},
			golangValue: time.Date(1970, time.January, 1, testTime.Hour(), testTime.Minute(), testTime.Second(), testTime.Nanosecond(), time.UTC),
		},
		{
			arrowType: &arrow.Decimal128Type{Precision: 9, Scale: 2},
			arrowValueFunc: func(t *testing.T, b array.Builder) {
				t.Helper()
				b.(*array.Decimal128Builder).Append(decimal128.FromU64(10))
			},
			golangValue: decimal128.FromU64(10),
		},
		{
			arrowType: &arrow.Decimal256Type{Precision: 10, Scale: 5},
			arrowValueFunc: func(t *testing.T, b array.Builder) {
				t.Helper()
				b.(*array.Decimal256Builder).Append(decimal256.FromU64(10))
			},
			golangValue: decimal256.FromU64(10),
		},
		{
			arrowType: arrow.SparseUnionOf([]arrow.Field{stringField, int32Field}, []arrow.UnionTypeCode{0, 1}),
			arrowValueFunc: func(t *testing.T, b array.Builder) {
				t.Helper()
				ub := b.(array.UnionBuilder)
				ub.Append(0)
				ub.Child(0).(*array.StringBuilder).Append("my-string")
				ub.Child(1).AppendEmptyValue()
			},
			golangValue: "my-string",
		},
		{
			arrowType: arrow.SparseUnionOf([]arrow.Field{stringField, int32Field}, []arrow.UnionTypeCode{0, 1}),
			arrowValueFunc: func(t *testing.T, b array.Builder) {
				t.Helper()
				ub := b.(array.UnionBuilder)
				ub.Append(1)
				ub.Child(1).(*array.Int32Builder).Append(100)
				ub.Child(0).AppendEmptyValue()

			},
			golangValue: int32(100),
		},
		{
			arrowType: arrow.DenseUnionOf([]arrow.Field{int32Field, stringField}, []arrow.UnionTypeCode{10, 20}),
			arrowValueFunc: func(t *testing.T, b array.Builder) {
				t.Helper()
				ub := b.(array.UnionBuilder)
				ub.Append(20)
				ub.Child(1).(*array.StringBuilder).Append("my-string")
			},
			golangValue: "my-string",
		},
		{
			arrowType: arrow.DenseUnionOf([]arrow.Field{int32Field, stringField}, []arrow.UnionTypeCode{10, 20}),
			arrowValueFunc: func(t *testing.T, b array.Builder) {
				t.Helper()
				b.(array.UnionBuilder).Append(10)
				b.(array.UnionBuilder).Child(0).(*array.Int32Builder).Append(100)
			},
			golangValue: int32(100),
		},
	}

	for i, test := range tests {
		t.Run(fmt.Sprintf("%d-%s", i, test.arrowType.String()), func(t *testing.T) {
			schema := arrow.NewSchema([]arrow.Field{{Type: test.arrowType}}, nil)
			recordBuilder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
			t.Cleanup(recordBuilder.Release)
			test.arrowValueFunc(t, recordBuilder.Field(0))
			record := recordBuilder.NewRecordBatch()
			t.Cleanup(record.Release)

			r := &rows{curRecord: record}
			dest := make([]driver.Value, 1)
			err := r.Next(dest)
			assert.NoError(t, err)
			assert.IsType(t, test.golangValue, dest[0])
			assert.Equal(t, test.golangValue, dest[0])
		})
	}
}

func TestArrFromVal(t *testing.T) {
	tests := []struct {
		value               any
		inputDataType       arrow.DataType
		expectedDataType    arrow.DataType
		expectedStringValue string
	}{
		{
			value:               true,
			expectedDataType:    arrow.FixedWidthTypes.Boolean,
			expectedStringValue: "true",
		},
		{
			value:               int8(1),
			expectedDataType:    arrow.PrimitiveTypes.Int8,
			expectedStringValue: "1",
		},
		{
			value:               uint8(1),
			expectedDataType:    arrow.PrimitiveTypes.Uint8,
			expectedStringValue: "1",
		},
		{
			value:               int16(1),
			expectedDataType:    arrow.PrimitiveTypes.Int16,
			expectedStringValue: "1",
		},
		{
			value:               uint16(1),
			expectedDataType:    arrow.PrimitiveTypes.Uint16,
			expectedStringValue: "1",
		},
		{
			value:               int32(1),
			expectedDataType:    arrow.PrimitiveTypes.Int32,
			expectedStringValue: "1",
		},
		{
			value:               uint32(1),
			expectedDataType:    arrow.PrimitiveTypes.Uint32,
			expectedStringValue: "1",
		},
		{
			value:               int64(1),
			expectedDataType:    arrow.PrimitiveTypes.Int64,
			expectedStringValue: "1",
		},
		{
			value:               uint64(1),
			expectedDataType:    arrow.PrimitiveTypes.Uint64,
			expectedStringValue: "1",
		},
		{
			value:               float32(1),
			expectedDataType:    arrow.PrimitiveTypes.Float32,
			expectedStringValue: "1",
		},
		{
			value:               float64(1),
			expectedDataType:    arrow.PrimitiveTypes.Float64,
			expectedStringValue: "1",
		},
		{
			value:               arrow.Date32FromTime(testTime),
			expectedDataType:    arrow.PrimitiveTypes.Date32,
			expectedStringValue: testTime.UTC().Truncate(24 * time.Hour).Format("2006-01-02"),
		},
		{
			value:               arrow.Date64FromTime(testTime),
			expectedDataType:    arrow.PrimitiveTypes.Date64,
			expectedStringValue: testTime.UTC().Truncate(24 * time.Hour).Format("2006-01-02"),
		},
		{
			value:               []byte("my-string"),
			expectedDataType:    arrow.BinaryTypes.Binary,
			expectedStringValue: base64.StdEncoding.EncodeToString([]byte("my-string")),
		},
		{
			value:               []byte("my-string"),
			inputDataType:       arrow.BinaryTypes.LargeBinary,
			expectedDataType:    arrow.BinaryTypes.LargeBinary,
			expectedStringValue: base64.StdEncoding.EncodeToString([]byte("my-string")),
		},
		{
			value:               "my-string",
			expectedDataType:    arrow.BinaryTypes.String,
			expectedStringValue: "my-string",
		},
		{
			value:               "my-string",
			inputDataType:       arrow.BinaryTypes.LargeString,
			expectedDataType:    arrow.BinaryTypes.LargeString,
			expectedStringValue: "my-string",
		},
		{
			value:               tstampSec,
			inputDataType:       &arrow.TimestampType{Unit: arrow.Second},
			expectedDataType:    &arrow.TimestampType{Unit: arrow.Second},
			expectedStringValue: testTime.UTC().Truncate(time.Second).Format("2006-01-02T15:04:05"),
		},
		{
			value:               tstampMilli,
			inputDataType:       &arrow.TimestampType{Unit: arrow.Millisecond},
			expectedDataType:    &arrow.TimestampType{Unit: arrow.Millisecond},
			expectedStringValue: testTime.UTC().Truncate(time.Millisecond).Format("2006-01-02T15:04:05.000"),
		},
		{
			value:               tstampMicro,
			inputDataType:       &arrow.TimestampType{Unit: arrow.Microsecond},
			expectedDataType:    &arrow.TimestampType{Unit: arrow.Microsecond},
			expectedStringValue: testTime.UTC().Truncate(time.Microsecond).Format("2006-01-02T15:04:05.000000"),
		},
		{
			value:               tstampNano,
			inputDataType:       &arrow.TimestampType{Unit: arrow.Nanosecond},
			expectedDataType:    &arrow.TimestampType{Unit: arrow.Nanosecond},
			expectedStringValue: testTime.UTC().Truncate(time.Nanosecond).Format("2006-01-02T15:04:05.000000000"),
		},
		{
			value:               testTime,
			inputDataType:       &arrow.TimestampType{Unit: arrow.Second},
			expectedDataType:    &arrow.TimestampType{Unit: arrow.Second},
			expectedStringValue: testTime.UTC().Truncate(time.Second).Format("2006-01-02T15:04:05"),
		},
		{
			value:               testTime,
			inputDataType:       &arrow.TimestampType{Unit: arrow.Millisecond},
			expectedDataType:    &arrow.TimestampType{Unit: arrow.Millisecond},
			expectedStringValue: testTime.UTC().Truncate(time.Millisecond).Format("2006-01-02T15:04:05.000"),
		},
		{
			value:               testTime,
			inputDataType:       &arrow.TimestampType{Unit: arrow.Microsecond},
			expectedDataType:    &arrow.TimestampType{Unit: arrow.Microsecond},
			expectedStringValue: testTime.UTC().Truncate(time.Microsecond).Format("2006-01-02T15:04:05.000000"),
		},
		{
			value:               testTime,
			inputDataType:       &arrow.TimestampType{Unit: arrow.Nanosecond},
			expectedDataType:    &arrow.TimestampType{Unit: arrow.Nanosecond},
			expectedStringValue: testTime.UTC().Truncate(time.Nanosecond).Format("2006-01-02T15:04:05.000000000"),
		},
	}
	for i, test := range tests {
		t.Run(fmt.Sprintf("%d-%T", i, test.value), func(t *testing.T) {
			arr, err := arrFromVal(test.value, test.inputDataType)
			require.NoError(t, err)

			assert.Equal(t, test.expectedDataType, arr.DataType())
			require.Equal(t, 1, arr.Len())
			assert.True(t, arr.IsValid(0))
			assert.Equal(t, test.expectedStringValue, arr.ValueStr(0))
		})
	}
}

// TestRowsStringValuesAreOwnedCopies is a regression test for a use-after-free:
// array.String.Value returns a string that aliases the Arrow data buffer, so
// handing it straight to database/sql leaves a dangling reference once the
// record batch (and its buffer, which for ADBC/C-Data results is C-owned) is
// released — the value then reads back as garbage. rows.Next must return an
// owned copy. This was surfaced by the arrow-go v18.7 bump.
func TestRowsStringValuesAreOwnedCopies(t *testing.T) {
	mem := memory.DefaultAllocator

	sb := array.NewStringBuilder(mem)
	sb.Append("UNKNOWN")
	strArr := sb.NewStringArray()
	defer strArr.Release()
	sb.Release()

	schema := arrow.NewSchema([]arrow.Field{{Name: "age", Type: arrow.BinaryTypes.String, Nullable: true}}, nil)
	rec := array.NewRecordBatch(schema, []arrow.Array{strArr}, 1)
	defer rec.Release()

	rdr, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
	require.NoError(t, err)
	defer rdr.Release()

	r := &rows{rdr: rdr}
	dest := make([]driver.Value, 1)
	require.NoError(t, r.Next(dest))

	got, ok := dest[0].(string)
	require.True(t, ok, "expected string, got %T", dest[0])
	require.Equal(t, "UNKNOWN", got)

	// Clobber the underlying Arrow data buffer. An owned copy is unaffected; a
	// zero-copy alias would now read back as the overwritten bytes.
	raw := strArr.ValueBytes()
	for i := range raw {
		raw[i] = 'X'
	}
	require.Equal(t, "UNKNOWN", got,
		"rows.Next returned a zero-copy alias of the Arrow buffer instead of an owned copy")
}

type queryRecordingDriver struct {
	newStmt func() *queryRecordingStmt
}

func (d *queryRecordingDriver) NewDatabase(map[string]string) (adbc.Database, error) {
	return &queryRecordingDB{driver: d}, nil
}

type queryRecordingDB struct {
	driver *queryRecordingDriver
}

func (db *queryRecordingDB) SetOptions(map[string]string) error { return nil }
func (db *queryRecordingDB) Open(context.Context) (adbc.Connection, error) {
	return &queryRecordingConn{driver: db.driver}, nil
}
func (db *queryRecordingDB) Close() error { return nil }

type queryRecordingConn struct {
	driver *queryRecordingDriver
}

func (c *queryRecordingConn) NewStatement() (adbc.Statement, error) {
	return c.driver.newStmt(), nil
}
func (c *queryRecordingConn) GetInfo(context.Context, []adbc.InfoCode) (array.RecordReader, error) {
	return nil, adbc.Error{Code: adbc.StatusNotImplemented}
}
func (c *queryRecordingConn) GetObjects(context.Context, adbc.ObjectDepth, *string, *string, *string, *string, []string) (array.RecordReader, error) {
	return nil, adbc.Error{Code: adbc.StatusNotImplemented}
}
func (c *queryRecordingConn) GetTableSchema(context.Context, *string, *string, string) (*arrow.Schema, error) {
	return nil, adbc.Error{Code: adbc.StatusNotImplemented}
}
func (c *queryRecordingConn) GetTableTypes(context.Context) (array.RecordReader, error) {
	return nil, adbc.Error{Code: adbc.StatusNotImplemented}
}
func (c *queryRecordingConn) Commit(context.Context) error   { return nil }
func (c *queryRecordingConn) Rollback(context.Context) error { return nil }
func (c *queryRecordingConn) Close() error                   { return nil }
func (c *queryRecordingConn) ReadPartition(context.Context, []byte) (array.RecordReader, error) {
	return nil, adbc.Error{Code: adbc.StatusNotImplemented}
}

type queryRecordingStmt struct {
	requirePrepareBeforeBind bool
	prepareErr               error
	execErr                  error

	calls      []string
	query      string
	prepared   bool
	boundCols  []string
	closeCount int
}

func (s *queryRecordingStmt) Close() error {
	s.calls = append(s.calls, "Close")
	s.closeCount++
	return nil
}

func (s *queryRecordingStmt) SetOption(string, string) error { return nil }

func (s *queryRecordingStmt) SetSqlQuery(query string) error {
	s.calls = append(s.calls, "SetSqlQuery")
	s.query = query
	return nil
}

func (s *queryRecordingStmt) Prepare(context.Context) error {
	s.calls = append(s.calls, "Prepare")
	if s.prepareErr != nil {
		return s.prepareErr
	}
	s.prepared = true
	return nil
}

func (s *queryRecordingStmt) Bind(_ context.Context, values arrow.RecordBatch) error {
	s.calls = append(s.calls, "Bind")
	if s.requirePrepareBeforeBind && !s.prepared {
		return adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "must call Prepare before calling Bind",
		}
	}
	s.boundCols = make([]string, values.NumCols())
	for i := range values.NumCols() {
		s.boundCols[i] = values.Column(int(i)).ValueStr(0)
	}
	return nil
}

func (s *queryRecordingStmt) ExecuteQuery(context.Context) (array.RecordReader, int64, error) {
	s.calls = append(s.calls, "ExecuteQuery")
	if s.execErr != nil {
		return nil, -1, s.execErr
	}
	schema := arrow.NewSchema([]arrow.Field{{Name: "val", Type: arrow.PrimitiveTypes.Int64}}, nil)
	bldr := array.NewInt64Builder(memory.DefaultAllocator)
	defer bldr.Release()
	bldr.Append(42)
	arr := bldr.NewArray()
	defer arr.Release()
	rec := array.NewRecordBatch(schema, []arrow.Array{arr}, 1)
	defer rec.Release()
	rdr, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
	return rdr, 1, err
}

func (s *queryRecordingStmt) ExecuteUpdate(context.Context) (int64, error) {
	return -1, adbc.Error{Code: adbc.StatusNotImplemented}
}
func (s *queryRecordingStmt) SetSubstraitPlan([]byte) error {
	return adbc.Error{Code: adbc.StatusNotImplemented}
}
func (s *queryRecordingStmt) BindStream(context.Context, array.RecordReader) error {
	return adbc.Error{Code: adbc.StatusNotImplemented}
}
func (s *queryRecordingStmt) GetParameterSchema() (*arrow.Schema, error) {
	return nil, adbc.Error{Code: adbc.StatusNotImplemented}
}
func (s *queryRecordingStmt) ExecutePartitions(context.Context) (*arrow.Schema, adbc.Partitions, int64, error) {
	return nil, adbc.Partitions{}, -1, adbc.Error{Code: adbc.StatusNotImplemented}
}

// TestConnQueryPrepareBehavior is a regression test for apache/arrow-adbc#3249.
// Per the ADBC specification (adbc.Statement.Bind), parameter binding applies to
// prepared statements (as enforced by drivers like Flight SQL). conn.QueryContext
// must call Prepare before Bind when query parameters are passed, ignore
// StatusNotImplemented from Prepare for drivers that support binding without
// Prepare, skip Prepare when no parameters are passed, and close the statement
// on any error.
func TestConnQueryPrepareBehavior(t *testing.T) {
	openTestDB := func(t *testing.T, newStmt func() *queryRecordingStmt) *sql.DB {
		t.Helper()
		connector, err := (Driver{Driver: &queryRecordingDriver{newStmt: newStmt}}).OpenConnector("k=v")
		require.NoError(t, err)
		db := sql.OpenDB(connector)
		t.Cleanup(func() {
			assert.NoError(t, db.Close())
		})
		return db
	}

	t.Run("parameterized query prepares before bind", func(t *testing.T) {
		var st *queryRecordingStmt
		db := openTestDB(t, func() *queryRecordingStmt {
			st = &queryRecordingStmt{requirePrepareBeforeBind: true}
			return st
		})

		var got int64
		const query = "SELECT * FROM t WHERE a = $1 AND b = $2"
		err := db.QueryRow(query, 1, "alpha").Scan(&got)
		require.NoError(t, err)
		assert.Equal(t, int64(42), got)
		assert.Equal(t, query, st.query)
		assert.Equal(t, []string{"SetSqlQuery", "Prepare", "Bind", "ExecuteQuery", "Close"}, st.calls)
		assert.Equal(t, []string{"1", "alpha"}, st.boundCols)
		assert.Equal(t, 1, st.closeCount)
	})

	t.Run("unparameterized query skips prepare", func(t *testing.T) {
		var st *queryRecordingStmt
		db := openTestDB(t, func() *queryRecordingStmt {
			st = &queryRecordingStmt{requirePrepareBeforeBind: true}
			return st
		})

		var got int64
		err := db.QueryRow("SELECT 42").Scan(&got)
		require.NoError(t, err)
		assert.Equal(t, int64(42), got)
		assert.Equal(t, "SELECT 42", st.query)
		assert.Equal(t, []string{"SetSqlQuery", "ExecuteQuery", "Close"}, st.calls)
		assert.Equal(t, 1, st.closeCount)
	})

	t.Run("prepare not implemented value error falls through to bind", func(t *testing.T) {
		var st *queryRecordingStmt
		db := openTestDB(t, func() *queryRecordingStmt {
			st = &queryRecordingStmt{
				prepareErr: adbc.Error{Code: adbc.StatusNotImplemented},
			}
			return st
		})

		var got int64
		err := db.QueryRow("SELECT * FROM t WHERE a = ?", 7).Scan(&got)
		require.NoError(t, err)
		assert.Equal(t, int64(42), got)
		assert.Equal(t, []string{"SetSqlQuery", "Prepare", "Bind", "ExecuteQuery", "Close"}, st.calls)
		assert.Equal(t, []string{"7"}, st.boundCols)
		assert.Equal(t, 1, st.closeCount)
	})

	t.Run("prepare not implemented pointer error falls through to bind", func(t *testing.T) {
		var st *queryRecordingStmt
		db := openTestDB(t, func() *queryRecordingStmt {
			st = &queryRecordingStmt{
				prepareErr: &adbc.Error{Code: adbc.StatusNotImplemented},
			}
			return st
		})

		var got int64
		err := db.QueryRow("SELECT * FROM t WHERE a = ?", 7).Scan(&got)
		require.NoError(t, err)
		assert.Equal(t, int64(42), got)
		assert.Equal(t, []string{"SetSqlQuery", "Prepare", "Bind", "ExecuteQuery", "Close"}, st.calls)
		assert.Equal(t, []string{"7"}, st.boundCols)
		assert.Equal(t, 1, st.closeCount)
	})

	t.Run("prepare error closes statement", func(t *testing.T) {
		var st *queryRecordingStmt
		db := openTestDB(t, func() *queryRecordingStmt {
			st = &queryRecordingStmt{
				prepareErr: adbc.Error{Code: adbc.StatusInvalidArgument, Msg: "syntax error"},
			}
			return st
		})

		rows, err := db.Query("SELECT * FROM bad WHERE a = $1", 1)
		require.Error(t, err)
		assert.Nil(t, rows)
		assert.ErrorContains(t, err, "syntax error")
		assert.Equal(t, []string{"SetSqlQuery", "Prepare", "Close"}, st.calls)
		assert.Equal(t, 1, st.closeCount)
	})

	t.Run("prepare pointer error closes statement", func(t *testing.T) {
		var st *queryRecordingStmt
		db := openTestDB(t, func() *queryRecordingStmt {
			st = &queryRecordingStmt{
				prepareErr: &adbc.Error{Code: adbc.StatusInvalidArgument, Msg: "syntax error"},
			}
			return st
		})

		rows, err := db.Query("SELECT * FROM bad WHERE a = $1", 1)
		require.Error(t, err)
		assert.Nil(t, rows)
		assert.ErrorContains(t, err, "syntax error")
		assert.Equal(t, []string{"SetSqlQuery", "Prepare", "Close"}, st.calls)
		assert.Equal(t, 1, st.closeCount)
	})

	t.Run("execute error closes statement", func(t *testing.T) {
		var st *queryRecordingStmt
		db := openTestDB(t, func() *queryRecordingStmt {
			st = &queryRecordingStmt{
				requirePrepareBeforeBind: true,
				execErr:                  adbc.Error{Code: adbc.StatusInternal, Msg: "boom"},
			}
			return st
		})

		rows, err := db.Query("SELECT * FROM t WHERE a = $1", 1)
		require.Error(t, err)
		assert.Nil(t, rows)
		assert.ErrorContains(t, err, "boom")
		assert.Equal(t, []string{"SetSqlQuery", "Prepare", "Bind", "ExecuteQuery", "Close"}, st.calls)
		assert.Equal(t, 1, st.closeCount)
	})

	// NamedValue.Ordinal is 1-based per database/sql/driver.NamedValue.
	t.Run("deprecated conn.Query uses 1-based ordinals and prepares", func(t *testing.T) {
		st := &queryRecordingStmt{requirePrepareBeforeBind: true}
		c := &conn{Conn: &queryRecordingConn{driver: &queryRecordingDriver{
			newStmt: func() *queryRecordingStmt { return st },
		}}}

		r, err := c.Query("SELECT * FROM t WHERE a = $1 AND b = $2", []driver.Value{int64(1), "beta"})
		require.NoError(t, err)
		require.NoError(t, r.Close())
		assert.Equal(t, []string{"SetSqlQuery", "Prepare", "Bind", "ExecuteQuery", "Close"}, st.calls)
		assert.Equal(t, []string{"1", "beta"}, st.boundCols)
		assert.Equal(t, 1, st.closeCount)
	})
}
