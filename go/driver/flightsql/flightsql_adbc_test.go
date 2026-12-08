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

// Tests that use the SQLite server example.

package flightsql_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-adbc/go/adbc/validation"
	driver "github.com/apache/arrow-adbc/go/driver/flightsql"
	"github.com/apache/arrow-adbc/go/driver/internal/driverbase"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql/example"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	_ "modernc.org/sqlite"
)

type HeaderServerMiddleware struct {
	recordedHeaders metadata.MD
}

func (hm *HeaderServerMiddleware) StartCall(ctx context.Context) context.Context {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		hm.recordedHeaders = metadata.Join(md, hm.recordedHeaders)
	}
	return ctx
}

func (hm *HeaderServerMiddleware) CallCompleted(context.Context, error) {}

type FlightSQLQuirks struct {
	srv    *example.SQLiteFlightSQLServer
	s      flight.Server
	middle HeaderServerMiddleware
	opts   []grpc.ServerOption
	db     *sql.DB

	done chan bool
	mem  *memory.CheckedAllocator
}

func (s *FlightSQLQuirks) SetupDriver(t *testing.T) adbc.Driver {
	s.middle.recordedHeaders = make(metadata.MD)

	var err error
	s.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
	s.s = flight.NewServerWithMiddleware([]flight.ServerMiddleware{flight.CreateServerMiddleware(&s.middle)}, s.opts...)
	require.NoError(t, err)
	s.srv, err = example.NewSQLiteFlightSQLServer(s.db)
	require.NoError(t, err)
	s.srv.Alloc = s.mem

	s.s.RegisterFlightService(flightsql.NewFlightServer(s.srv))
	require.NoError(t, s.s.Init("localhost:0"))
	s.s.SetShutdownOnSignals(os.Interrupt, os.Kill)
	s.done = make(chan bool)
	go func() {
		defer close(s.done)
		_ = s.s.Serve()
	}()

	return driver.NewDriver(s.mem)
}

func (s *FlightSQLQuirks) TearDownDriver(t *testing.T, _ adbc.Driver) {
	if s.done == nil {
		return
	}

	s.s.Shutdown()
	<-s.done
	s.srv = nil
	s.mem.AssertSize(t, 0)
	s.done = nil
}

func (s *FlightSQLQuirks) DatabaseOptions() map[string]string {
	return map[string]string{
		adbc.OptionKeyURI: "grpc+tcp://" + s.s.Addr().String(),
	}
}

func (s *FlightSQLQuirks) getSqlTypeFromArrowType(dt arrow.DataType) string {
	switch dt.ID() {
	case arrow.INT8, arrow.INT16, arrow.INT32, arrow.INT64:
		return "integer"
	case arrow.FLOAT32:
		return "float"
	case arrow.FLOAT64:
		return "double"
	case arrow.STRING:
		return "text"
	default:
		return ""
	}
}

type srvQuery string

func (s srvQuery) GetQuery() string { return string(s) }

func (s srvQuery) GetTransactionId() []byte { return nil }

func writeTo(arr arrow.Array, idx int, w io.Writer) {
	switch arr := arr.(type) {
	case *array.Int8:
		_, _ = fmt.Fprint(w, arr.Value(idx))
	case *array.Uint8:
		_, _ = fmt.Fprint(w, arr.Value(idx))
	case *array.Int16:
		_, _ = fmt.Fprint(w, arr.Value(idx))
	case *array.Uint16:
		_, _ = fmt.Fprint(w, arr.Value(idx))
	case *array.Int32:
		_, _ = fmt.Fprint(w, arr.Value(idx))
	case *array.Uint32:
		_, _ = fmt.Fprint(w, arr.Value(idx))
	case *array.Int64:
		_, _ = fmt.Fprint(w, arr.Value(idx))
	case *array.Uint64:
		_, _ = fmt.Fprint(w, arr.Value(idx))
	case *array.Float32:
		_, _ = fmt.Fprint(w, arr.Value(idx))
	case *array.Float64:
		_, _ = fmt.Fprint(w, arr.Value(idx))
	case *array.String:
		_, _ = fmt.Fprintf(w, `"%s"`, arr.Value(idx))
	}
}

func (s *FlightSQLQuirks) CreateSampleTable(tableName string, r arrow.RecordBatch) error {
	var b strings.Builder
	b.WriteString("CREATE TABLE ")
	b.WriteString(tableName)
	b.WriteString(" (")
	for i := 0; i < int(r.NumCols()); i++ {
		if i != 0 {
			b.WriteString(", ")
		}
		f := r.Schema().Field(i)
		b.WriteString(f.Name)
		b.WriteByte(' ')
		b.WriteString(s.getSqlTypeFromArrowType(f.Type))
	}
	b.WriteString(")")

	_, err := s.srv.DoPutCommandStatementUpdate(context.Background(), srvQuery(b.String()))
	if err != nil {
		return err
	}

	insertQueryPrefix := "INSERT INTO " + tableName + " VALUES ("
	for i := 0; i < int(r.NumRows()); i++ {
		b.Reset()
		b.WriteString(insertQueryPrefix)

		for j := 0; j < int(r.NumCols()); j++ {
			if j != 0 {
				b.WriteString(", ")
			}

			col := r.Column(j)
			writeTo(col, j, &b)
		}

		b.WriteString(")")
		_, err := s.srv.DoPutCommandStatementUpdate(context.Background(), srvQuery(b.String()))
		if err != nil {
			return err
		}
	}

	return nil
}

func (s *FlightSQLQuirks) DropTable(cnxn adbc.Connection, tblname string) (err error) {
	stmt, err := cnxn.NewStatement()
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, stmt.Close())
	}()

	if err = stmt.SetSqlQuery(`DROP TABLE IF EXISTS ` + tblname); err != nil {
		return err
	}

	_, err = stmt.ExecuteUpdate(context.Background())
	return err
}

func (s *FlightSQLQuirks) Alloc() memory.Allocator    { return s.mem }
func (s *FlightSQLQuirks) BindParameter(_ int) string { return "?" }

// SupportsBulkIngest returns false because the example SQLite test server does
// not implement DoPutCommandStatementIngest. The driver itself supports bulk
// ingest via FlightSQL's ExecuteIngest when connected to a server that supports
// it - see BulkIngestTestServer and TestBulkIngest for those tests.
func (s *FlightSQLQuirks) SupportsBulkIngest(string) bool     { return false }
func (s *FlightSQLQuirks) SupportsConcurrentStatements() bool { return true }
func (s *FlightSQLQuirks) SupportsCurrentCatalogSchema() bool { return false }

// The driver supports it, but the server we use for testing does not.
func (s *FlightSQLQuirks) SupportsErrorIngestIncompatibleSchema() bool { return true }
func (s *FlightSQLQuirks) SupportsExecuteSchema() bool                 { return false }
func (s *FlightSQLQuirks) SupportsGetSetOptions() bool                 { return true }
func (s *FlightSQLQuirks) SupportsPartitionedData() bool               { return true }
func (s *FlightSQLQuirks) SupportsStatistics() bool                    { return false }
func (s *FlightSQLQuirks) SupportsTransactions() bool                  { return true }
func (s *FlightSQLQuirks) SupportsGetParameterSchema() bool            { return false }
func (s *FlightSQLQuirks) SupportsDynamicParameterBinding() bool       { return true }

func expectedDriverVersions() (string, string) {
	driverVersion, arrowVersion := driverbase.UnknownVersion, driverbase.UnknownVersion
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "vcs.modified" && setting.Value == "true" {
				driverVersion = "-dev"
			}
		}
		for _, dep := range info.Deps {
			if strings.HasPrefix(dep.Path, "github.com/apache/arrow-go/") {
				if dep.Version != "" {
					arrowVersion = dep.Version
				}
				break
			}
		}
	}
	return driverVersion, arrowVersion
}

func (s *FlightSQLQuirks) GetMetadata(code adbc.InfoCode) interface{} {
	switch code {
	case adbc.InfoDriverName:
		return "ADBC Flight SQL Driver - Go"
	case adbc.InfoDriverVersion:
		driverVersion, _ := expectedDriverVersions()
		return driverVersion
	case adbc.InfoDriverArrowVersion:
		_, arrowVersion := expectedDriverVersions()
		return arrowVersion
	case adbc.InfoDriverADBCVersion:
		return adbc.AdbcVersion1_1_0
	case adbc.InfoVendorName:
		return "db_name"
	case adbc.InfoVendorVersion:
		return "sqlite 3"
	case adbc.InfoVendorArrowVersion:
		return arrow.PkgVersion
	}

	return nil
}

func (s *FlightSQLQuirks) SampleTableSchemaMetadata(tblName string, dt arrow.DataType) arrow.Metadata {
	switch dt.ID() {
	case arrow.STRING:
		return arrow.MetadataFrom(map[string]string{
			flightsql.ScaleKey: "15", flightsql.IsReadOnlyKey: "0", flightsql.IsAutoIncrementKey: "0",
			flightsql.TableNameKey: tblName,
		})
	default:
		return arrow.MetadataFrom(map[string]string{
			flightsql.ScaleKey: "15", flightsql.IsReadOnlyKey: "0", flightsql.IsAutoIncrementKey: "0",
			flightsql.TableNameKey: tblName, flightsql.PrecisionKey: "10",
		})
	}
}

func (s *FlightSQLQuirks) Catalog() string  { return "main" }
func (s *FlightSQLQuirks) DBSchema() string { return "" }

func TestADBCFlightSQL(t *testing.T) {
	db, err := example.CreateDB()
	require.NoError(t, err)
	defer validation.CheckedClose(t, db)

	q := &FlightSQLQuirks{db: db}
	suite.Run(t, &validation.DatabaseTests{Quirks: q})
	suite.Run(t, &validation.ConnectionTests{Quirks: q})
	suite.Run(t, &validation.StatementTests{Quirks: q})

	suite.Run(t, &DefaultDialOptionsTests{Quirks: q})
	suite.Run(t, &HeaderTests{Quirks: q})
	suite.Run(t, &OptionTests{Quirks: q})
	suite.Run(t, &PartitionTests{Quirks: q})
	suite.Run(t, &StatementTests{Quirks: q})
	suite.Run(t, &TLSTests{Quirks: &FlightSQLQuirks{db: db}})
	suite.Run(t, &ConnectionTests{})
	suite.Run(t, &DomainSocketTests{db: db})
}

func executeFlightSQLTraceQuery(t *testing.T, tracingOpts map[string]string) {
	t.Helper()

	// TODO: Reuse example.CreateDB() here after apache/arrow-go#916 isolates
	// the shared in-memory SQLite database per call.
	db, err := sql.Open("sqlite", fmt.Sprintf("file:trace-%d?mode=memory&cache=private", time.Now().UnixNano()))
	require.NoError(t, err)
	defer validation.CheckedClose(t, db)

	q := &FlightSQLQuirks{db: db}
	drv := q.SetupDriver(t)
	defer q.TearDownDriver(t, drv)

	opts := q.DatabaseOptions()
	for key, value := range tracingOpts {
		opts[key] = value
	}

	adbcDB, err := drv.NewDatabase(opts)
	require.NoError(t, err)
	defer validation.CheckedClose(t, adbcDB)

	cnxn, err := adbcDB.Open(context.Background())
	require.NoError(t, err)
	defer validation.CheckedClose(t, cnxn)

	stmt, err := cnxn.NewStatement()
	require.NoError(t, err)
	defer validation.CheckedClose(t, stmt)

	require.NoError(t, stmt.SetSqlQuery("SELECT 1"))
	reader, _, err := stmt.ExecuteQuery(context.Background())
	require.NoError(t, err)
	defer reader.Release()

	for reader.Next() {
	}
	require.NoError(t, reader.Err())
}

func traceFiles(t *testing.T, traceDir string) []string {
	t.Helper()

	files, err := filepath.Glob(filepath.Join(traceDir, "*.jsonl"))
	require.NoError(t, err)
	return files
}

func setDefaultTracingFolder(t *testing.T) string {
	t.Helper()

	tempDir := t.TempDir()
	switch runtime.GOOS {
	case "windows":
		localAppDataDir := filepath.Join(tempDir, "AppData", "Local")
		t.Setenv("LocalAppData", localAppDataDir)
		return filepath.Join(localAppDataDir, "ADBC", "Traces")
	case "darwin":
		t.Setenv("HOME", tempDir)
		return filepath.Join(tempDir, "Library", "Application Support", "ADBC", "Traces")
	default:
		stateDir := filepath.Join(tempDir, ".local", "state")
		t.Setenv("XDG_STATE_HOME", stateDir)
		t.Setenv("HOME", tempDir)
		return filepath.Join(stateDir, "adbc", "traces")
	}
}

func TestFlightSQLTracingAdbcFileExporterCanBeEnabledAndDisabled(t *testing.T) {
	t.Run("enabled", func(t *testing.T) {
		traceDir := t.TempDir()
		executeFlightSQLTraceQuery(t, map[string]string{
			adbc.OptionKeyTelemetryTracesExporter:   string(adbc.TelemetryExporterAdbcFile),
			adbc.OptionKeyTelemetryTracesFolderPath: traceDir,
		})

		files := traceFiles(t, traceDir)
		require.NotEmpty(t, files)

		var traceOutput strings.Builder
		for _, file := range files {
			data, err := os.ReadFile(file)
			require.NoError(t, err)
			traceOutput.Write(data)
		}

		output := traceOutput.String()
		require.Contains(t, output, "FlightSQL.Database.Open")
		require.Contains(t, output, "FlightSQL.Database.Close")
		require.Contains(t, output, "FlightSQL.Statement.ExecuteQuery")
	})

	t.Run("disabled", func(t *testing.T) {
		traceDir := t.TempDir()
		executeFlightSQLTraceQuery(t, map[string]string{
			adbc.OptionKeyTelemetryTracesExporter:   string(adbc.TelemetryExporterNone),
			adbc.OptionKeyTelemetryTracesFolderPath: traceDir,
		})

		require.Empty(t, traceFiles(t, traceDir))
	})
}

func TestFlightSQLTracingAdbcFileExporterUsesDefaultFolder(t *testing.T) {
	defaultTraceDir := setDefaultTracingFolder(t)

	executeFlightSQLTraceQuery(t, map[string]string{
		adbc.OptionKeyTelemetryTracesExporter: string(adbc.TelemetryExporterAdbcFile),
	})

	require.NotEmpty(t, traceFiles(t, defaultTraceDir))
}

func TestFlightSQLTracingFolderOptionOverridesDefaultFolder(t *testing.T) {
	defaultTraceDir := setDefaultTracingFolder(t)
	overrideTraceDir := t.TempDir()

	executeFlightSQLTraceQuery(t, map[string]string{
		adbc.OptionKeyTelemetryTracesExporter:   string(adbc.TelemetryExporterAdbcFile),
		adbc.OptionKeyTelemetryTracesFolderPath: overrideTraceDir,
	})

	require.NotEmpty(t, traceFiles(t, overrideTraceDir))
	_, err := os.Stat(defaultTraceDir)
	require.ErrorIs(t, err, os.ErrNotExist)
}

// TestFlightSQLTracingCleansUpAfterConstructionFailure verifies that failures
// after tracing initialization closes the exporter and release its file handles.
// Removing the trace directory must succeed after URI or option validation fails.
func TestFlightSQLTracingCleansUpAfterConstructionFailure(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)
	drv := driver.NewDriver(alloc)

	for _, test := range []struct {
		name    string
		uri     string
		extraOp map[string]string
	}{
		{name: "invalid URI", uri: "grpc://%"},
		{name: "invalid option", uri: "grpc://localhost", extraOp: map[string]string{"unknown option": "value"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			traceDir := t.TempDir()
			opts := map[string]string{
				adbc.OptionKeyURI:                       test.uri,
				adbc.OptionKeyTelemetryTracesExporter:   string(adbc.TelemetryExporterAdbcFile),
				adbc.OptionKeyTelemetryTracesFolderPath: traceDir,
			}
			for key, value := range test.extraOp {
				opts[key] = value
			}

			_, err := drv.NewDatabase(opts)
			require.Error(t, err)
			require.IsType(t, adbc.Error{}, err)
			require.NoError(t, os.RemoveAll(traceDir))
		})
	}
}

// Run the test suite, but validating that a header set on the database is ALWAYS passed

type FlightSQLWithHeaderQuirks struct {
	FlightSQLQuirks
}

func (s *FlightSQLWithHeaderQuirks) SetupDriver(t *testing.T) adbc.Driver {
	var err error
	s.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
	// Enforce that a particular header is present on ALL requests
	s.s = flight.NewServerWithMiddleware([]flight.ServerMiddleware{
		{
			Unary: func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
				if md, ok := metadata.FromIncomingContext(ctx); ok {
					vals := md.Get("x-expected")
					if slices.Contains(vals, "open sesame") {
						return handler(ctx, req)
					}
				}
				return nil, fmt.Errorf("missing expected header")
			},
			Stream: func(srv interface{}, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
				ctx := stream.Context()
				if md, ok := metadata.FromIncomingContext(ctx); ok {
					vals := md.Get("x-expected")
					if slices.Contains(vals, "open sesame") {
						return handler(srv, stream)
					}
				}
				return fmt.Errorf("missing expected header")
			},
		},
	}, s.opts...)
	require.NoError(t, err)
	s.srv, err = example.NewSQLiteFlightSQLServer(s.db)
	require.NoError(t, err)
	s.srv.Alloc = s.mem

	s.s.RegisterFlightService(flightsql.NewFlightServer(s.srv))
	require.NoError(t, s.s.Init("localhost:0"))
	s.s.SetShutdownOnSignals(os.Interrupt, os.Kill)
	s.done = make(chan bool)
	go func() {
		defer close(s.done)
		_ = s.s.Serve()
	}()

	return driver.NewDriver(s.mem)
}

func (s *FlightSQLWithHeaderQuirks) DatabaseOptions() map[string]string {
	return map[string]string{
		adbc.OptionKeyURI: "grpc+tcp://" + s.s.Addr().String(),
		driver.OptionRPCCallHeaderPrefix + "x-expected": "open sesame",
	}
}

func TestADBCFlightSQLWithHeader(t *testing.T) {
	// XXX: arrow-go uses a shared DB so CreateDB can't be called more than once in a process
	db, err := sql.Open("sqlite", "file:adbcwithheader?mode=memory&cache=private")
	require.NoError(t, err)
	defer validation.CheckedClose(t, db)

	q := &FlightSQLWithHeaderQuirks{FlightSQLQuirks{db: db}}
	suite.Run(t, &validation.DatabaseTests{Quirks: q})
	suite.Run(t, &validation.ConnectionTests{Quirks: q})
	suite.Run(t, &validation.StatementTests{Quirks: q})
	suite.Run(t, &OptionTests{Quirks: q})
	suite.Run(t, &PartitionTests{Quirks: q})
	suite.Run(t, &StatementTests{Quirks: q})
}

// Driver-specific tests

type DefaultDialOptionsTests struct {
	suite.Suite

	Driver adbc.Driver
	Quirks validation.DriverQuirks

	ctx context.Context
	DB  adbc.Database
}

func (suite *DefaultDialOptionsTests) SetupSuite() {
	suite.Driver = suite.Quirks.SetupDriver(suite.T())

	var err error
	suite.ctx = context.Background()
	suite.DB, err = suite.Driver.NewDatabase(suite.Quirks.DatabaseOptions())
	suite.NoError(err)

	cnxn, err := suite.DB.Open(suite.ctx)
	suite.NoError(err)
	defer validation.CheckedClose(suite.T(), cnxn)

	stmt, err := cnxn.NewStatement()
	suite.NoError(err)
	defer validation.CheckedClose(suite.T(), stmt)

	// Construct huge table
	suite.NoError(stmt.SetSqlQuery("CREATE TABLE huge (str)"))
	_, err = stmt.ExecuteUpdate(suite.ctx)
	suite.NoError(err)

	// 4 KiB
	suite.NoError(stmt.SetSqlQuery("INSERT INTO huge (str) VALUES (printf('%.*c', 4096, '!'))"))
	_, err = stmt.ExecuteUpdate(suite.ctx)
	suite.NoError(err)

	// 4 MiB
	suite.NoError(stmt.SetSqlQuery("INSERT INTO huge (str) SELECT * FROM huge"))
	for i := 0; i < 10; i++ {
		_, err = stmt.ExecuteUpdate(suite.ctx)
		suite.NoError(err)
	}
}

func (suite *DefaultDialOptionsTests) TearDownSuite() {
	suite.Quirks.TearDownDriver(suite.T(), suite.Driver)
	suite.NoError(suite.DB.Close())
	suite.DB = nil
	suite.Driver = nil
}

func (suite *DefaultDialOptionsTests) TestMaxIncomingMessageSizeDefault() {
	opts := suite.Quirks.DatabaseOptions()
	opts["adbc.flight.sql.client_option.with_max_msg_size"] = "1000000"
	db, err := suite.Driver.NewDatabase(opts)
	suite.NoError(err)
	defer validation.CheckedClose(suite.T(), db)

	cnxn, err := db.Open(suite.ctx)
	suite.NoError(err)
	defer validation.CheckedClose(suite.T(), cnxn)

	stmt, err := cnxn.NewStatement()
	suite.NoError(err)
	defer validation.CheckedClose(suite.T(), stmt)

	suite.NoError(stmt.SetSqlQuery("SELECT * FROM huge"))
	reader, _, err := stmt.ExecuteQuery(suite.ctx)
	suite.NoError(err)
	defer reader.Release()

	for reader.Next() {
	}
	suite.ErrorContains(reader.Err(), "received message larger than max")
}

func (suite *DefaultDialOptionsTests) TestMaxIncomingMessageSizeLow() {
	cnxn, err := suite.DB.Open(suite.ctx)
	suite.NoError(err)
	defer validation.CheckedClose(suite.T(), cnxn)

	stmt, err := cnxn.NewStatement()
	suite.NoError(err)
	defer validation.CheckedClose(suite.T(), stmt)

	suite.NoError(stmt.SetSqlQuery("SELECT * FROM huge"))
	reader, _, err := stmt.ExecuteQuery(suite.ctx)
	suite.NoError(err)
	defer reader.Release()

	for reader.Next() {
	}
	suite.NoError(reader.Err())
}

type OptionTests struct {
	suite.Suite

	Driver adbc.Driver
	Quirks validation.DriverQuirks
}

func (suite *OptionTests) SetupTest() {
	suite.Driver = suite.Quirks.SetupDriver(suite.T())
}

func (suite *OptionTests) TearDownTest() {
	suite.Quirks.TearDownDriver(suite.T(), suite.Driver)
	suite.Driver = nil
}

func (suite *OptionTests) TestMutualTLS() {
	// Just checks that the option is accepted - doesn't actually configure TLS
	options := suite.Quirks.DatabaseOptions()

	options["adbc.flight.sql.client_option.mtls_cert_chain"] = "certs"
	_, err := suite.Driver.NewDatabase(options)
	suite.Require().ErrorContains(err, "Must provide both")

	options["adbc.flight.sql.client_option.mtls_private_key"] = "key"
	_, err = suite.Driver.NewDatabase(options)
	suite.Require().ErrorContains(err, "Invalid mTLS certificate")

	delete(options, "adbc.flight.sql.client_option.mtls_cert_chain")
	_, err = suite.Driver.NewDatabase(options)
	suite.Require().ErrorContains(err, "Must provide both")
}

func (suite *OptionTests) TestOverrideHostname() {
	// Just checks that the option is accepted - doesn't actually configure TLS
	options := suite.Quirks.DatabaseOptions()
	options["adbc.flight.sql.client_option.tls_override_hostname"] = "hostname"
	_, err := suite.Driver.NewDatabase(options)
	suite.Require().NoError(err)
}

func (suite *OptionTests) TestAuthority() {
	// Just checks that the option is accepted
	options := suite.Quirks.DatabaseOptions()
	options["adbc.flight.sql.client_option.authority"] = "hostname"
	_, err := suite.Driver.NewDatabase(options)
	suite.Require().NoError(err)
}

func (suite *OptionTests) TestRootCerts() {
	// Just checks that the option is accepted - doesn't actually configure TLS
	options := suite.Quirks.DatabaseOptions()
	options["adbc.flight.sql.client_option.tls_root_certs"] = "these are not valid certs"
	_, err := suite.Driver.NewDatabase(options)
	suite.Require().ErrorContains(err, "Invalid value for database option 'adbc.flight.sql.client_option.tls_root_certs': failed to append certificates")
}

func (suite *OptionTests) TestSkipVerify() {
	options := suite.Quirks.DatabaseOptions()
	options["adbc.flight.sql.client_option.tls_skip_verify"] = "true"
	_, err := suite.Driver.NewDatabase(options)
	suite.Require().NoError(err)

	options = suite.Quirks.DatabaseOptions()
	options["adbc.flight.sql.client_option.tls_skip_verify"] = "false"
	_, err = suite.Driver.NewDatabase(options)
	suite.Require().NoError(err)

	options = suite.Quirks.DatabaseOptions()
	options["adbc.flight.sql.client_option.tls_skip_verify"] = "invalid"
	_, err = suite.Driver.NewDatabase(options)
	suite.Require().ErrorContains(err, "Invalid value for database option 'adbc.flight.sql.client_option.tls_skip_verify': 'invalid'")
}

func (suite *OptionTests) TestUnknownOption() {
	options := suite.Quirks.DatabaseOptions()
	options["unknown option"] = "unknown value"
	_, err := suite.Driver.NewDatabase(options)
	suite.Require().ErrorContains(err, "Unknown database option 'unknown option'")
}

type PartitionTests struct {
	suite.Suite

	Driver adbc.Driver
	Quirks validation.DriverQuirks

	DB   adbc.Database
	Cnxn adbc.Connection
	ctx  context.Context
}

func (suite *PartitionTests) SetupTest() {
	suite.Driver = suite.Quirks.SetupDriver(suite.T())
	var err error
	suite.DB, err = suite.Driver.NewDatabase(suite.Quirks.DatabaseOptions())
	suite.Require().NoError(err)
	suite.ctx = context.Background()
	suite.Cnxn, err = suite.DB.Open(suite.ctx)
	suite.Require().NoError(err)
}

func (suite *PartitionTests) TearDownTest() {
	suite.Require().NoError(suite.Cnxn.Close())
	suite.Quirks.TearDownDriver(suite.T(), suite.Driver)
	suite.Cnxn = nil
	suite.NoError(suite.DB.Close())
	suite.DB = nil
	suite.Driver = nil
}

func (suite *PartitionTests) TestIntrospectPartitions() {
	stmt, err := suite.Cnxn.NewStatement()
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), stmt)

	suite.Require().NoError(stmt.SetSqlQuery("SELECT 42"))

	_, partitions, _, err := stmt.ExecutePartitions(context.Background())
	suite.Require().NoError(err)
	suite.Require().Equal(uint64(1), partitions.NumPartitions)

	info := &flight.FlightInfo{}
	suite.Require().NoError(proto.Unmarshal(partitions.PartitionIDs[0], info))
	suite.Require().Equal(int64(-1), info.TotalBytes)
	suite.Require().Equal(int64(-1), info.TotalRecords)
	suite.Require().Equal(1, len(info.Endpoint))
	suite.Require().Equal(0, len(info.Endpoint[0].Location))
}

type StatementTests struct {
	suite.Suite

	Driver adbc.Driver
	Quirks validation.DriverQuirks

	DB   adbc.Database
	Cnxn adbc.Connection
	Stmt adbc.Statement
	ctx  context.Context
}

func (suite *StatementTests) SetupTest() {
	suite.Driver = suite.Quirks.SetupDriver(suite.T())
	var err error
	suite.DB, err = suite.Driver.NewDatabase(suite.Quirks.DatabaseOptions())

	suite.Require().NoError(err)
	suite.ctx = context.Background()
	suite.Cnxn, err = suite.DB.Open(suite.ctx)
	suite.Require().NoError(err)
	suite.Stmt, err = suite.Cnxn.NewStatement()
	suite.Require().NoError(err)
}

func (suite *StatementTests) TearDownTest() {
	suite.Require().NoError(suite.Stmt.Close())
	suite.Require().NoError(suite.Cnxn.Close())
	suite.Quirks.TearDownDriver(suite.T(), suite.Driver)
	suite.Cnxn = nil
	suite.NoError(suite.DB.Close())
	suite.DB = nil
	suite.Driver = nil
}

func (suite *StatementTests) TestDuplicateColumnNames() {
	suite.NoError(suite.Stmt.SetSqlQuery("SELECT 1 as a, 2 as a"))
	reader, _, err := suite.Stmt.ExecuteQuery(suite.ctx)
	suite.NoError(err)
	defer reader.Release()

	suite.Len(reader.Schema().Fields(), 2)
	suite.Equal(reader.Schema().Field(0).Name, "a")
	suite.Equal(reader.Schema().Field(1).Name, "a")

	for reader.Next() {
	}
	suite.NoError(reader.Err())
}

func (suite *StatementTests) TestQueueSizeOption() {
	var err error
	option := "adbc.rpc.result_queue_size"

	err = suite.Stmt.SetOption(option, "")
	suite.Require().ErrorContains(err, "Invalid value for statement option '"+option+"': '' is not a positive integer")

	err = suite.Stmt.SetOption(option, "foo")
	suite.Require().ErrorContains(err, "Invalid value for statement option '"+option+"': 'foo' is not a positive integer")

	err = suite.Stmt.SetOption(option, "-1")
	suite.Require().ErrorContains(err, "Invalid value for statement option '"+option+"': '-1' is not a positive integer")

	err = suite.Stmt.SetOption(option, "1")
	suite.Require().NoError(err)
}

func (suite *StatementTests) TestSubstrait() {
	err := suite.Stmt.SetSubstraitPlan([]byte("foo"))
	suite.Require().NoError(err)

	_, _, err = suite.Stmt.ExecuteQuery(context.Background())
	suite.Require().ErrorContains(err, "not implemented")
	var adbcError adbc.Error
	suite.ErrorAs(err, &adbcError)
	suite.Equal(adbc.StatusNotImplemented, adbcError.Code)
}

func (suite *StatementTests) TestSubstraitWithBind() {
	// Expected from ADBC Statement contract and issue 3249: setting a Substrait
	// plan with bound parameters routes through CreatePreparedSubstraitPlan
	// (Unimplemented on the SQLite example server) rather than the bulk-ingest
	// missing-target error, and clears the staged bind immediately on failure.
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(suite.T(), 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "a", Type: arrow.PrimitiveTypes.Int64}}, nil)
	bldr := array.NewRecordBuilder(alloc, schema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
	batch := bldr.NewRecordBatch()

	suite.Require().NoError(suite.Stmt.SetSubstraitPlan([]byte("foo")))
	suite.Require().NoError(suite.Stmt.Bind(suite.ctx, batch))
	batch.Release()

	_, _, err := suite.Stmt.ExecuteQuery(suite.ctx)
	var adbcError adbc.Error
	suite.Require().ErrorAs(err, &adbcError)
	suite.Equal(adbc.StatusNotImplemented, adbcError.Code)
	alloc.AssertSize(suite.T(), 0)

	// Reusing the statement for a plain query must return a single row.
	suite.Require().NoError(suite.Stmt.SetSqlQuery("SELECT 7"))
	rdr, _, err := suite.Stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	var got []int64
	for rdr.Next() {
		col := rdr.RecordBatch().Column(0).(*array.Int64)
		for i := 0; i < col.Len(); i++ {
			got = append(got, col.Value(i))
		}
	}
	suite.Require().NoError(rdr.Err())
	suite.Equal([]int64{7}, got)
}

func (suite *StatementTests) TestStagedBindClearedOnReconfigureAndPrepareError() {
	// Regression checks for staged-bind cleanup: switching queries or hitting an
	// implicit Prepare error must release the staged bind immediately so later
	// unparameterized queries return a single row instead of repeating per bound row.
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(suite.T(), 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "a", Type: arrow.PrimitiveTypes.Int64}}, nil)
	makeTwoRowBatch := func() arrow.RecordBatch {
		bldr := array.NewRecordBuilder(alloc, schema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
		return bldr.NewRecordBatch()
	}
	assertSingleSeven := func() {
		rdr, _, err := suite.Stmt.ExecuteQuery(suite.ctx)
		suite.Require().NoError(err)
		defer rdr.Release()

		var got []int64
		for rdr.Next() {
			col := rdr.RecordBatch().Column(0).(*array.Int64)
			for i := 0; i < col.Len(); i++ {
				got = append(got, col.Value(i))
			}
		}
		suite.Require().NoError(rdr.Err())
		suite.Equal([]int64{7}, got)
	}

	suite.Run("ImplicitPrepareError", func() {
		batch := makeTwoRowBatch()
		suite.Require().NoError(suite.Stmt.SetSqlQuery("SELECT FROM"))
		suite.Require().NoError(suite.Stmt.Bind(suite.ctx, batch))
		batch.Release()

		_, _, err := suite.Stmt.ExecuteQuery(suite.ctx)
		suite.Require().Error(err)
		alloc.AssertSize(suite.T(), 0)

		suite.Require().NoError(suite.Stmt.SetSqlQuery("SELECT 7"))
		assertSingleSeven()
	})

	suite.Run("SwitchSqlQuery", func() {
		batch := makeTwoRowBatch()
		suite.Require().NoError(suite.Stmt.SetSqlQuery("SELECT ?"))
		suite.Require().NoError(suite.Stmt.Bind(suite.ctx, batch))
		batch.Release()

		suite.Require().NoError(suite.Stmt.SetSqlQuery("SELECT 7"))
		alloc.AssertSize(suite.T(), 0)
		assertSingleSeven()
	})

	suite.Run("SwitchFromIngestTargetToSqlQuery", func() {
		batch := makeTwoRowBatch()
		suite.Require().NoError(suite.Stmt.SetOption(adbc.OptionKeyIngestTargetTable, "unused_table"))
		suite.Require().NoError(suite.Stmt.Bind(suite.ctx, batch))
		batch.Release()

		suite.Require().NoError(suite.Stmt.SetSqlQuery("SELECT 7"))
		alloc.AssertSize(suite.T(), 0)
		assertSingleSeven()
	})
}

func (suite *StatementTests) TestBindWithoutPrepareExecuteUpdateInTransaction() {
	// Implicitly prepared ExecuteUpdate must close its temporary server handle on
	// return so committing a transaction does not leave a stale closed handle on
	// the statement for subsequent bound updates.
	const tableName = "bind_without_prepare_txn_update"
	suite.Require().NoError(suite.Quirks.DropTable(suite.Cnxn, tableName))
	defer func() {
		suite.NoError(suite.Quirks.DropTable(suite.Cnxn, tableName))
	}()

	suite.Require().NoError(suite.Stmt.SetSqlQuery("CREATE TABLE " + tableName + " (k INTEGER, v TEXT)"))
	_, err := suite.Stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	suite.Require().NoError(suite.Cnxn.(adbc.PostInitOptions).SetOption(adbc.OptionKeyAutoCommit, adbc.OptionValueDisabled))
	defer func() {
		suite.NoError(suite.Cnxn.(adbc.PostInitOptions).SetOption(adbc.OptionKeyAutoCommit, adbc.OptionValueEnabled))
	}()

	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(suite.T(), 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "k", Type: arrow.PrimitiveTypes.Int64},
		{Name: "v", Type: arrow.BinaryTypes.String},
	}, nil)
	makeBatch := func(k int64, v string) arrow.RecordBatch {
		bldr := array.NewRecordBuilder(alloc, schema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int64Builder).Append(k)
		bldr.Field(1).(*array.StringBuilder).Append(v)
		return bldr.NewRecordBatch()
	}

	suite.Require().NoError(suite.Stmt.SetSqlQuery("INSERT INTO " + tableName + " (k, v) VALUES (?, ?)"))

	batch1 := makeBatch(1, "one")
	suite.Require().NoError(suite.Stmt.Bind(suite.ctx, batch1))
	batch1.Release()
	n, err := suite.Stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(1, n)
	alloc.AssertSize(suite.T(), 0)

	// Implicit ExecuteUpdate must not leave the statement in explicitly prepared state.
	_, err = suite.Stmt.GetParameterSchema()
	var adbcErr adbc.Error
	suite.Require().ErrorAs(err, &adbcErr)
	suite.Equal(adbc.StatusInvalidState, adbcErr.Code)

	suite.Require().NoError(suite.Cnxn.Commit(suite.ctx))

	// Reusing the same statement in the next transaction must succeed.
	batch2 := makeBatch(2, "two")
	suite.Require().NoError(suite.Stmt.Bind(suite.ctx, batch2))
	batch2.Release()
	n, err = suite.Stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(1, n)
	alloc.AssertSize(suite.T(), 0)

	suite.Require().NoError(suite.Cnxn.Commit(suite.ctx))

	suite.Require().NoError(suite.Stmt.SetSqlQuery("SELECT count(*) FROM " + tableName))
	rdr, _, err := suite.Stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.Require().True(rdr.Next())
	suite.EqualValues(2, rdr.RecordBatch().Column(0).(*array.Int64).Value(0))
	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

// Regression tests for apache/arrow-adbc#3249: SetSqlQuery + Bind/BindStream
// must execute without requiring an explicit Prepare call first.
func (suite *StatementTests) TestBindWithoutPrepareExecuteQuery() {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "int64s", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "strings", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), schema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{42, -42, 0}, []bool{true, true, false})
	bldr.Field(1).(*array.StringBuilder).AppendValues([]string{"alpha", "", "gamma"}, []bool{true, false, true})
	batch := bldr.NewRecordBatch()
	defer batch.Release()

	suite.Require().NoError(suite.Stmt.SetSqlQuery("SELECT ?, ?"))
	suite.Require().NoError(suite.Stmt.Bind(suite.ctx, batch))

	rdr, _, err := suite.Stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	var nrows int64
	for rdr.Next() {
		rec := rdr.RecordBatch()
		start, end := nrows, nrows+rec.NumRows()
		suite.True(array.SliceEqual(rec.Column(0), 0, rec.NumRows(), batch.Column(0), start, end))
		suite.True(array.SliceEqual(rec.Column(1), 0, rec.NumRows(), batch.Column(1), start, end))
		nrows += rec.NumRows()
	}
	suite.EqualValues(3, nrows)
	suite.Require().NoError(rdr.Err())

	// Reusing the statement for a plain unparameterized query must not retain the prior bind.
	suite.Require().NoError(suite.Stmt.SetSqlQuery("SELECT 7"))
	rdr2, _, err := suite.Stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr2.Release()

	suite.Require().True(rdr2.Next())
	suite.EqualValues(7, rdr2.RecordBatch().Column(0).(*array.Int64).Value(0))
	suite.False(rdr2.Next())
	suite.Require().NoError(rdr2.Err())
}

func (suite *StatementTests) TestBindStreamWithoutPrepareExecuteQuery() {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "v", Type: arrow.PrimitiveTypes.Int64},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), schema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{10, 20}, nil)
	rec1 := bldr.NewRecordBatch()
	defer rec1.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{30}, nil)
	rec2 := bldr.NewRecordBatch()
	defer rec2.Release()

	stream, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec1, rec2})
	suite.Require().NoError(err)
	defer stream.Release()

	suite.Require().NoError(suite.Stmt.SetSqlQuery("SELECT ?"))
	suite.Require().NoError(suite.Stmt.BindStream(suite.ctx, stream))

	rdr, _, err := suite.Stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	var got []int64
	for rdr.Next() {
		col := rdr.RecordBatch().Column(0).(*array.Int64)
		for i := 0; i < col.Len(); i++ {
			got = append(got, col.Value(i))
		}
	}
	suite.Require().NoError(rdr.Err())
	suite.Equal([]int64{10, 20, 30}, got)
}

func (suite *StatementTests) TestBindWithoutPrepareExecuteUpdate() {
	const tableName = "bind_without_prepare_update"
	suite.Require().NoError(suite.Quirks.DropTable(suite.Cnxn, tableName))
	defer func() {
		suite.NoError(suite.Quirks.DropTable(suite.Cnxn, tableName))
	}()

	suite.Require().NoError(suite.Stmt.SetSqlQuery("CREATE TABLE " + tableName + " (k INTEGER, v TEXT)"))
	_, err := suite.Stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "k", Type: arrow.PrimitiveTypes.Int64},
		{Name: "v", Type: arrow.BinaryTypes.String},
	}, nil)
	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), schema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
	bldr.Field(1).(*array.StringBuilder).AppendValues([]string{"one", "two"}, nil)
	batch := bldr.NewRecordBatch()
	defer batch.Release()

	suite.Require().NoError(suite.Stmt.SetSqlQuery("INSERT INTO " + tableName + " (k, v) VALUES (?, ?)"))
	suite.Require().NoError(suite.Stmt.Bind(suite.ctx, batch))
	n, err := suite.Stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(2, n)

	// BindStream without Prepare on a fresh SQL query.
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{3}, nil)
	bldr.Field(1).(*array.StringBuilder).AppendValues([]string{"three"}, nil)
	batch2 := bldr.NewRecordBatch()
	defer batch2.Release()

	stream, err := array.NewRecordReader(schema, []arrow.RecordBatch{batch2})
	suite.Require().NoError(err)
	defer stream.Release()

	suite.Require().NoError(suite.Stmt.SetSqlQuery("INSERT INTO " + tableName + " (k, v) VALUES (?, ?)"))
	suite.Require().NoError(suite.Stmt.BindStream(suite.ctx, stream))
	n, err = suite.Stmt.ExecuteUpdate(suite.ctx)
	suite.Require().NoError(err)
	suite.EqualValues(1, n)

	suite.Require().NoError(suite.Stmt.SetSqlQuery("SELECT count(*) FROM " + tableName))
	rdr, _, err := suite.Stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.Require().True(rdr.Next())
	suite.EqualValues(3, rdr.RecordBatch().Column(0).(*array.Int64).Value(0))
	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *StatementTests) TestBindBeforePrepare() {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "v", Type: arrow.PrimitiveTypes.Int64},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), schema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{99}, nil)
	batch := bldr.NewRecordBatch()
	defer batch.Release()

	// Bind before Prepare must transfer staged parameters into the prepared statement.
	suite.Require().NoError(suite.Stmt.SetSqlQuery("SELECT ?"))
	suite.Require().NoError(suite.Stmt.Bind(suite.ctx, batch))
	suite.Require().NoError(suite.Stmt.Prepare(suite.ctx))
	// Calling Prepare again while already prepared must be a no-op and keep bound values.
	suite.Require().NoError(suite.Stmt.Prepare(suite.ctx))

	rdr, _, err := suite.Stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.Require().True(rdr.Next())
	suite.EqualValues(99, rdr.RecordBatch().Column(0).(*array.Int64).Value(0))
	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())

	// BindStream before Prepare must transfer the staged stream into the prepared statement.
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{101, 102}, nil)
	batch2 := bldr.NewRecordBatch()
	defer batch2.Release()

	stream, err := array.NewRecordReader(schema, []arrow.RecordBatch{batch2})
	suite.Require().NoError(err)
	defer stream.Release()

	suite.Require().NoError(suite.Stmt.SetSqlQuery("SELECT ?"))
	suite.Require().NoError(suite.Stmt.BindStream(suite.ctx, stream))
	suite.Require().NoError(suite.Stmt.Prepare(suite.ctx))

	rdr2, _, err := suite.Stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr2.Release()

	var got []int64
	for rdr2.Next() {
		col := rdr2.RecordBatch().Column(0).(*array.Int64)
		for i := 0; i < col.Len(); i++ {
			got = append(got, col.Value(i))
		}
	}
	suite.Require().NoError(rdr2.Err())
	suite.Equal([]int64{101, 102}, got)

	// Unbinding a prepared statement with nil stream must not panic.
	suite.Require().NoError(suite.Stmt.BindStream(suite.ctx, nil))
}

func (suite *StatementTests) TestBindWithoutPrepareExecutePartitions() {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "v", Type: arrow.PrimitiveTypes.Int64},
	}, nil)

	bldr := array.NewRecordBuilder(suite.Quirks.Alloc(), schema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{123}, nil)
	batch := bldr.NewRecordBatch()
	defer batch.Release()

	suite.Require().NoError(suite.Stmt.SetSqlQuery("SELECT ?"))
	suite.Require().NoError(suite.Stmt.Bind(suite.ctx, batch))

	_, partitions, _, err := suite.Stmt.ExecutePartitions(suite.ctx)
	suite.Require().NoError(err)
	suite.Require().Equal(uint64(1), partitions.NumPartitions)

	rdr, err := suite.Cnxn.ReadPartition(suite.ctx, partitions.PartitionIDs[0])
	suite.Require().NoError(err)
	defer rdr.Release()

	suite.Require().True(rdr.Next())
	suite.EqualValues(123, rdr.RecordBatch().Column(0).(*array.Int64).Value(0))
	suite.False(rdr.Next())
	suite.Require().NoError(rdr.Err())
}

func (suite *StatementTests) TestUnknownOption() {
	err := suite.Stmt.SetOption("unknown option", "")
	suite.Require().ErrorContains(err, "Unknown statement option 'unknown option'")
}

type HeaderTests struct {
	suite.Suite

	Driver adbc.Driver
	Quirks *FlightSQLQuirks

	DB   adbc.Database
	Cnxn adbc.Connection
	ctx  context.Context
}

func (suite *HeaderTests) SetupTest() {
	suite.Driver = suite.Quirks.SetupDriver(suite.T())
	var err error
	opts := suite.Quirks.DatabaseOptions()
	opts[driver.OptionAuthorizationHeader] = "auth-header-token"
	opts["adbc.flight.sql.rpc.call_header.x-header-one"] = "value 1"
	suite.DB, err = suite.Driver.NewDatabase(opts)

	suite.Require().NoError(err)
	suite.ctx = context.Background()
	suite.Cnxn, err = suite.DB.Open(suite.ctx)
	suite.Require().NoError(err)
}

func (suite *HeaderTests) TearDownTest() {
	suite.Require().NoError(suite.Cnxn.Close())
	suite.Quirks.TearDownDriver(suite.T(), suite.Driver)
	suite.Cnxn = nil
	suite.NoError(suite.DB.Close())
	suite.DB = nil
	suite.Driver = nil
}

func (suite *HeaderTests) TestDatabaseOptAuthorization() {
	stmt, err := suite.Cnxn.NewStatement()
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), stmt)

	suite.Require().NoError(stmt.SetSqlQuery("timeout"))
	_, _, err = stmt.ExecuteQuery(suite.ctx)
	suite.Error(err)

	suite.Contains(suite.Quirks.middle.recordedHeaders.Get("authorization"), "auth-header-token")
}

func (suite *HeaderTests) TestUserAgent() {
	stmt, err := suite.Cnxn.NewStatement()
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), stmt)

	suite.Require().NoError(stmt.SetSqlQuery("timeout"))
	_, _, err = stmt.ExecuteQuery(suite.ctx)
	suite.Error(err)

	userAgents := suite.Quirks.middle.recordedHeaders.Get("user-agent")
	suite.NotEmpty(userAgents)
	for _, agent := range userAgents {
		suite.Contains(agent, "ADBC Flight SQL Driver")
		suite.Contains(agent, "grpc-go")
	}
}

func (suite *HeaderTests) TestConnection() {
	// can't change authorization header on connection, you have to set it
	// as an option on the database object when creating the connection.
	suite.Require().Error(suite.Cnxn.(adbc.PostInitOptions).
		SetOption(driver.OptionAuthorizationHeader, "auth-cnxn-token"))
	suite.Require().NoError(suite.Cnxn.(adbc.PostInitOptions).
		SetOption("adbc.flight.sql.rpc.call_header.x-span-id", "my span id"))

	stmt, err := suite.Cnxn.NewStatement()
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), stmt)

	suite.Require().NoError(suite.Cnxn.(adbc.PostInitOptions).
		SetOption("adbc.flight.sql.rpc.call_header.x-user-agent", "Flight SQL ADBC"))

	suite.Require().NoError(stmt.SetSqlQuery("timeout"))
	_, _, err = stmt.ExecuteQuery(suite.ctx)
	suite.Error(err)

	suite.Contains(suite.Quirks.middle.recordedHeaders.Get("authorization"), "auth-header-token")
	suite.Contains(suite.Quirks.middle.recordedHeaders.Get("x-span-id"), "my span id")
	// adding a header to the connection *after* constructing a statement does not
	// propagate to the statement. This is important, for example, if you wanted
	// different open telemetry headers on different statements of a connection.
	suite.NotContains(suite.Quirks.middle.recordedHeaders, "x-user-agent")
}

func (suite *HeaderTests) TestStatement() {
	// inherit connection headers
	suite.Require().NoError(suite.Cnxn.(adbc.PostInitOptions).
		SetOption("adbc.flight.sql.rpc.call_header.x-span-id", "my span id"))

	stmt, err := suite.Cnxn.NewStatement()
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), stmt)

	// changes do not propagate to previously created statements
	suite.Require().NoError(suite.Cnxn.(adbc.PostInitOptions).
		SetOption("adbc.flight.sql.rpc.call_header.x-span-id", "super span id"))

	suite.Require().NoError(stmt.SetSqlQuery("timeout"))
	_, _, err = stmt.ExecuteQuery(suite.ctx)
	suite.Error(err)
	suite.Contains(suite.Quirks.middle.recordedHeaders.Get("x-span-id"), "my span id")
	suite.Quirks.middle.recordedHeaders = metadata.MD{}

	// set to empty string to remove it
	suite.Require().NoError(stmt.(adbc.PostInitOptions).
		SetOption("adbc.flight.sql.rpc.call_header.x-span-id", ""))
	_, _, err = stmt.ExecuteQuery(suite.ctx)
	suite.Error(err)
	suite.NotContains(suite.Quirks.middle.recordedHeaders, "x-span-id")
	suite.Quirks.middle.recordedHeaders = metadata.MD{}

	suite.Require().NoError(stmt.(adbc.PostInitOptions).
		SetOption("adbc.flight.sql.rpc.call_header.x-span-id", "my span id"))

	_, _, err = stmt.ExecuteQuery(suite.ctx)
	suite.Error(err)
	suite.Contains(suite.Quirks.middle.recordedHeaders.Get("x-span-id"), "my span id")
	suite.Quirks.middle.recordedHeaders = metadata.MD{}
}

func (suite *HeaderTests) TestCombined() {
	suite.Require().NoError(suite.Cnxn.(adbc.PostInitOptions).
		SetOption("adbc.flight.sql.rpc.call_header.x-header-two", "value 2"))

	stmt, err := suite.Cnxn.NewStatement()
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), stmt)

	suite.Require().NoError(stmt.(adbc.PostInitOptions).
		SetOption("adbc.flight.sql.rpc.call_header.x-header-three", "value 3"))
	suite.Require().NoError(stmt.SetSqlQuery("timeout"))
	_, _, err = stmt.ExecuteQuery(suite.ctx)
	suite.Error(err)

	// added in setuptest for database options
	suite.Contains(suite.Quirks.middle.recordedHeaders.Get("x-header-one"), "value 1")
	suite.Contains(suite.Quirks.middle.recordedHeaders.Get("x-header-two"), "value 2")
	suite.Contains(suite.Quirks.middle.recordedHeaders.Get("x-header-three"), "value 3")
}

func (suite *HeaderTests) TestPrepared() {
	stmt, err := suite.Cnxn.NewStatement()
	suite.Require().NoError(err)

	suite.Require().NoError(stmt.SetSqlQuery("select 1"))

	suite.Require().NoError(suite.Cnxn.(adbc.PostInitOptions).
		SetOption("adbc.flight.sql.rpc.call_header.x-header-one", "value 1"))
	suite.Require().NoError(stmt.Prepare(suite.ctx))

	suite.Require().NoError(stmt.SetOption("adbc.flight.sql.rpc.call_header.x-header-two", "value 2"))
	suite.Require().NoError(stmt.Close())

	suite.Contains(suite.Quirks.middle.recordedHeaders.Get("x-header-one"), "value 1")
	suite.Contains(suite.Quirks.middle.recordedHeaders.Get("x-header-two"), "value 2")
}

type TLSTests struct {
	suite.Suite

	Driver adbc.Driver
	Quirks *FlightSQLQuirks

	DB   adbc.Database
	Cnxn adbc.Connection
	Stmt adbc.Statement
	ctx  context.Context
}

func (suite *TLSTests) SetupTest() {
	var err error

	// Generate a self-signed certificate in-process for testing
	privKey, err := rsa.GenerateKey(rand.Reader, 2048)
	suite.Require().NoError(err)
	certTemplate := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			Organization: []string{"Unit Tests Incorporated"},
		},
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback},
		NotBefore:             time.Now(),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	certDer, err := x509.CreateCertificate(rand.Reader, &certTemplate, &certTemplate, &privKey.PublicKey, privKey)
	suite.Require().NoError(err)
	buffer := &bytes.Buffer{}
	suite.Require().NoError(pem.Encode(buffer, &pem.Block{Type: "CERTIFICATE", Bytes: certDer}))
	certBytes := make([]byte, buffer.Len())
	copy(certBytes, buffer.Bytes())
	buffer.Reset()
	suite.Require().NoError(pem.Encode(buffer, &pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(privKey)}))
	keyBytes := make([]byte, buffer.Len())
	copy(keyBytes, buffer.Bytes())

	cert, err := tls.X509KeyPair(certBytes, keyBytes)
	suite.Require().NoError(err)

	suite.Require().NoError(err)
	tlsConfig := &tls.Config{Certificates: []tls.Certificate{cert}}
	tlsCreds := credentials.NewTLS(tlsConfig)
	suite.Quirks.opts = []grpc.ServerOption{grpc.Creds(tlsCreds)}

	suite.Driver = suite.Quirks.SetupDriver(suite.T())
	suite.DB, err = suite.Driver.NewDatabase(map[string]string{
		adbc.OptionKeyURI: "grpc+tls://" + suite.Quirks.s.Addr().String(),
		"adbc.flight.sql.client_option.tls_skip_verify": "true",
	})

	suite.Require().NoError(err)
	suite.ctx = context.Background()
	suite.Cnxn, err = suite.DB.Open(suite.ctx)
	suite.Require().NoError(err)
	suite.Stmt, err = suite.Cnxn.NewStatement()
	suite.Require().NoError(err)
}

func (suite *TLSTests) TearDownTest() {
	suite.Require().NoError(suite.Stmt.Close())
	suite.Require().NoError(suite.Cnxn.Close())
	suite.Quirks.TearDownDriver(suite.T(), suite.Driver)
	suite.Cnxn = nil
	suite.NoError(suite.DB.Close())
	suite.DB = nil
	suite.Driver = nil
}

func (suite *TLSTests) TestSimpleQuery() {
	suite.NoError(suite.Stmt.SetSqlQuery("SELECT 1"))
	reader, _, err := suite.Stmt.ExecuteQuery(suite.ctx)
	suite.NoError(err)
	defer reader.Release()

	for reader.Next() {
	}
	suite.NoError(reader.Err())
}

func (suite *TLSTests) TestFlightSQLSchemeDefaultTLS() {
	db, err := suite.Driver.NewDatabase(map[string]string{
		adbc.OptionKeyURI: "flightsql://" + suite.Quirks.s.Addr().String(),
		"adbc.flight.sql.client_option.tls_skip_verify": "true",
	})
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), db)

	cnxn, err := db.Open(suite.ctx)
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), cnxn)
}

func (suite *TLSTests) TestFlightSQLSchemeExplicitTLS() {
	db, err := suite.Driver.NewDatabase(map[string]string{
		adbc.OptionKeyURI: "flightsql://" + suite.Quirks.s.Addr().String() + "?transport=tls",
		"adbc.flight.sql.client_option.tls_skip_verify": "true",
	})
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), db)

	cnxn, err := db.Open(suite.ctx)
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), cnxn)
}

func (suite *TLSTests) TestInvalidOptions() {
	db, err := suite.Driver.NewDatabase(map[string]string{
		adbc.OptionKeyURI: "grpc+tls://" + suite.Quirks.s.Addr().String(),
		"adbc.flight.sql.client_option.tls_skip_verify": "false",
	})
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), db)

	cnxn, err := db.Open(suite.ctx)
	suite.Require().NoError(err)
	stmt, err := cnxn.NewStatement()
	suite.Require().NoError(err)

	suite.NoError(stmt.SetSqlQuery("SELECT 1"))
	_, _, err = stmt.ExecuteQuery(suite.ctx)
	suite.Contains(err.Error(), "connection error")
}

type ConnectionTests struct {
	suite.Suite

	alloc   *memory.CheckedAllocator
	server  flight.Server
	service *flight.BaseFlightServer

	Driver adbc.Driver
	DB     adbc.Database
	Cnxn   adbc.Connection
	ctx    context.Context
}

func (suite *ConnectionTests) SetupSuite() {
	suite.alloc = memory.NewCheckedAllocator(memory.DefaultAllocator)

	suite.server = flight.NewServerWithMiddleware(nil)
	suite.NoError(suite.server.Init("localhost:0"))
	suite.service = &flight.BaseFlightServer{}
	suite.server.RegisterFlightService(suite.service)

	go func() {
		// Explicitly ignore error
		_ = suite.server.Serve()
	}()

	var err error
	suite.ctx = context.Background()
	suite.Driver = driver.NewDriver(suite.alloc)
	suite.DB, err = suite.Driver.NewDatabase(map[string]string{
		adbc.OptionKeyURI: "grpc+tcp://" + suite.server.Addr().String(),
	})
	suite.Require().NoError(err)
	suite.Cnxn, err = suite.DB.Open(suite.ctx)
	suite.Require().NoError(err)
}

func (suite *ConnectionTests) TearDownSuite() {
	suite.NoError(suite.DB.Close())
	suite.server.Shutdown()
	suite.alloc.AssertSize(suite.T(), 0)
}

func (suite *ConnectionTests) TestGetInfo() {
	reader, err := suite.Cnxn.GetInfo(suite.ctx, []adbc.InfoCode{})
	// Should not error, even though server does not implement GetInfo
	suite.Require().NoError(err)
	defer reader.Release()

	driverName := false
	driverVersion := false
	driverArrowVersion := false
	for reader.Next() {
		code := reader.RecordBatch().Column(0).(*array.Uint32)
		values := reader.RecordBatch().Column(1).(*array.DenseUnion)
		stringValues := values.Field(0).(*array.String)
		for i := 0; i < int(reader.RecordBatch().NumRows()); i++ {
			switch adbc.InfoCode(code.Value(i)) {
			case adbc.InfoDriverName:
				{
					driverName = true
					suite.Require().Equal("ADBC Flight SQL Driver - Go", stringValues.Value(int(values.ValueOffset(i))))
				}
			case adbc.InfoDriverVersion:
				{
					driverVersion = true
					// Version values are checked by TestMetadataGetInfo.
				}
			case adbc.InfoDriverArrowVersion:
				{
					driverArrowVersion = true
					// Version values are checked by TestMetadataGetInfo.
				}
			}
		}
	}
	suite.Require().NoError(reader.Err())

	suite.Require().True(driverName)
	suite.Require().True(driverVersion)
	suite.Require().True(driverArrowVersion)
}

func (suite *ConnectionTests) TestFlightSQLSchemeTCP() {
	db, err := suite.Driver.NewDatabase(map[string]string{
		adbc.OptionKeyURI: "flightsql://" + suite.server.Addr().String() + "?transport=tcp",
	})
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), db)

	cnxn, err := db.Open(suite.ctx)
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), cnxn)
}

type DomainSocketTests struct {
	suite.Suite

	alloc   *memory.CheckedAllocator
	server  flight.Server
	service *example.SQLiteFlightSQLServer
	db      *sql.DB

	Driver adbc.Driver
	DB     adbc.Database
	Cnxn   adbc.Connection
	Stmt   adbc.Statement
	ctx    context.Context
}

func (suite *DomainSocketTests) SetupSuite() {
	// This doesn't appear to run under Windows
	// transport: Error while dialing: dial unix
	// /Users/RUNNER~1/AppData/Local/Temp/adbc-flight-sql-tests-1919020904/adbc.sock:
	// connect: A socket operation encountered a dead network.
	if runtime.GOOS == "windows" {
		suite.T().Skip()
	}

	suite.alloc = memory.NewCheckedAllocator(memory.DefaultAllocator)

	tempDir, err := os.MkdirTemp("", "adbc-flight-sql-tests-*")
	suite.NoError(err)
	defer func() {
		err := os.RemoveAll(tempDir)
		if err != nil {
			log.Printf("Failed to remove temp dir: %v", err)
		}
	}()

	listenSocket := filepath.Join(tempDir, "adbc.sock")

	listener, err := net.Listen("unix", listenSocket)
	suite.NoError(err)

	suite.server = flight.NewServerWithMiddleware(nil)
	suite.service, err = example.NewSQLiteFlightSQLServer(suite.db)
	suite.NoError(err)
	suite.server.RegisterFlightService(flightsql.NewFlightServer(suite.service))
	suite.server.InitListener(listener)

	go func() {
		// Explicitly ignore error
		_ = suite.server.Serve()
	}()

	suite.ctx = context.Background()
	suite.Driver = driver.NewDriver(suite.alloc)

	if runtime.GOOS == "windows" {
		// Remove drive letter and reverse slash directions in path
		listenSocket = strings.ReplaceAll(listenSocket[2:], "\\", "/")
	}

	suite.DB, err = suite.Driver.NewDatabase(map[string]string{
		adbc.OptionKeyURI: "grpc+unix://" + listenSocket,
	})
	suite.Require().NoError(err)
	suite.Cnxn, err = suite.DB.Open(suite.ctx)
	suite.Require().NoError(err)
	suite.Stmt, err = suite.Cnxn.NewStatement()
	suite.Require().NoError(err)
}

func (suite *DomainSocketTests) TearDownSuite() {
	suite.Require().NoError(suite.Stmt.Close())
	suite.Require().NoError(suite.Cnxn.Close())
	suite.NoError(suite.DB.Close())
	suite.server.Shutdown()
	suite.alloc.AssertSize(suite.T(), 0)
}

func (suite *DomainSocketTests) TestSimpleQueryDomainSocket() {
	suite.NoError(suite.Stmt.SetSqlQuery("SELECT 1"))
	reader, _, err := suite.Stmt.ExecuteQuery(suite.ctx)
	suite.NoError(err)
	defer reader.Release()

	for reader.Next() {
	}
	suite.NoError(reader.Err())
}

func (suite *DomainSocketTests) TestFlightSQLSchemeUnixSocket() {
	db, err := suite.Driver.NewDatabase(map[string]string{
		adbc.OptionKeyURI: "flightsql://" + suite.server.Addr().String() + "?transport=unix",
	})
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), db)

	cnxn, err := db.Open(suite.ctx)
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), cnxn)
}

func TestFlightSQLSchemeInvalidURIs(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)
	drv := driver.NewDriver(alloc)

	tests := []struct {
		name string
		uri  string
	}{
		{"unrecognized transport", "flightsql://user:sentinel@localhost:1234?transport=sentinel"},
		{"host with unix transport", "flightsql://localhost:1234/socket?transport=unix"},
		{"path with tcp transport", "flightsql://localhost:1234/socket?transport=tcp"},
		{"path with default (tls) transport", "flightsql://localhost:1234/socket"},
		{"unix transport without a path", "flightsql://?transport=unix"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, err := drv.NewDatabase(map[string]string{
				adbc.OptionKeyURI: tt.uri,
			})
			require.NoError(t, err)
			defer validation.CheckedClose(t, db)

			_, err = db.Open(context.Background())
			require.Error(t, err)
			require.NotContains(t, err.Error(), tt.uri)
			require.NotContains(t, err.Error(), "sentinel")
			var adbcErr adbc.Error
			require.ErrorAs(t, err, &adbcErr)
			require.Equal(t, adbc.StatusInvalidArgument, adbcErr.Code)
		})
	}
}

func TestMalformedURISecrets(t *testing.T) {
	drv := driver.NewDriver(memory.DefaultAllocator)
	for _, tc := range []struct{ uri, diagnostic string }{
		{"grpc://user:sentinel%ZZ@localhost", "invalid URL escape"},
		{"grpc://localhost:sentinel", "invalid port"},
		{"grpc://user:sentinel@bad host/db", "invalid character in host name"},
		{"grpc://user:sentinel@[::1/db", "missing ']' in host"},
		{":sentinel", "missing protocol scheme"},
		{"grpc://host/\nsentinel", "net/url: invalid control character in URL"},
		{"grpc://bad user:sentinel@host/db", "net/url: invalid userinfo"},
		{"1:sentinel", "first path segment in URL cannot contain colon"},
	} {
		t.Run(tc.diagnostic, func(t *testing.T) {
			_, err := drv.NewDatabase(map[string]string{adbc.OptionKeyURI: tc.uri})
			require.Error(t, err)
			require.NotContains(t, err.Error(), "sentinel")
			var adbcErr adbc.Error
			require.ErrorAs(t, err, &adbcErr)
			require.Equal(t, adbc.StatusInvalidArgument, adbcErr.Code)
			require.Equal(t, "Invalid URI: "+tc.diagnostic, adbcErr.Msg)
			require.Nil(t, errors.Unwrap(err))
		})
	}
}
