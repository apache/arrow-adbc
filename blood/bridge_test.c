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

#include "bridge.c"
#include <assert.h>
#include <stddef.h>

_Static_assert(sizeof(struct AdbcDatabase) == 16, "Database size");
_Static_assert(_Alignof(struct AdbcDatabase) == 8, "Database align");
_Static_assert(offsetof(struct AdbcDatabase, private_data) == 0, "Database.data");
_Static_assert(offsetof(struct AdbcDatabase, private_driver) == 8, "Database.driver");

_Static_assert(sizeof(struct AdbcConnection) == 16, "Connection size");
_Static_assert(_Alignof(struct AdbcConnection) == 8, "Connection align");
_Static_assert(offsetof(struct AdbcConnection, private_data) == 0, "Connection.data");
_Static_assert(offsetof(struct AdbcConnection, private_driver) == 8, "Connection.driver");

_Static_assert(sizeof(struct AdbcStatement) == 16, "Statement size");
_Static_assert(_Alignof(struct AdbcStatement) == 8, "Statement align");
_Static_assert(offsetof(struct AdbcStatement, private_data) == 0, "Statement.data");
_Static_assert(offsetof(struct AdbcStatement, private_driver) == 8, "Statement.driver");

_Static_assert(sizeof(struct AdbcError) == 48, "Error size");
_Static_assert(_Alignof(struct AdbcError) == 8, "Error align");
_Static_assert(offsetof(struct AdbcError, message) == 0, "Error.message");
_Static_assert(offsetof(struct AdbcError, vendor_code) == 8, "Error.vendor_code");
_Static_assert(offsetof(struct AdbcError, sqlstate) == 12, "Error.state_low");
_Static_assert(offsetof(struct AdbcError, sqlstate[4]) == 16, "Error.state_high");
_Static_assert(offsetof(struct AdbcError, release) == 24, "Error.release");
_Static_assert(offsetof(struct AdbcError, private_data) == 32, "Error.data");
_Static_assert(offsetof(struct AdbcError, private_driver) == 40, "Error.driver");

_Static_assert(sizeof(struct AdbcPartitions) == 40, "Partitions size");
_Static_assert(_Alignof(struct AdbcPartitions) == 8, "Partitions align");
_Static_assert(offsetof(struct AdbcPartitions, num_partitions) == 0, "Partitions.count");
_Static_assert(offsetof(struct AdbcPartitions, partitions) == 8, "Partitions.partitions");
_Static_assert(offsetof(struct AdbcPartitions, partition_lengths) == 16,
               "Partitions.lengths");
_Static_assert(offsetof(struct AdbcPartitions, private_data) == 24, "Partitions.data");
_Static_assert(offsetof(struct AdbcPartitions, release) == 32, "Partitions.release");

_Static_assert(sizeof(struct ArrowSchema) == 72, "Schema size");
_Static_assert(_Alignof(struct ArrowSchema) == 8, "Schema align");
_Static_assert(offsetof(struct ArrowSchema, format) == 0, "Schema.format");
_Static_assert(offsetof(struct ArrowSchema, name) == 8, "Schema.name");
_Static_assert(offsetof(struct ArrowSchema, metadata) == 16, "Schema.metadata");
_Static_assert(offsetof(struct ArrowSchema, flags) == 24, "Schema.flags");
_Static_assert(offsetof(struct ArrowSchema, n_children) == 32, "Schema.n_children");
_Static_assert(offsetof(struct ArrowSchema, children) == 40, "Schema.children");
_Static_assert(offsetof(struct ArrowSchema, dictionary) == 48, "Schema.dictionary");
_Static_assert(offsetof(struct ArrowSchema, release) == 56, "Schema.release");
_Static_assert(offsetof(struct ArrowSchema, private_data) == 64, "Schema.data");

_Static_assert(sizeof(struct ArrowArray) == 80, "Array size");
_Static_assert(_Alignof(struct ArrowArray) == 8, "Array align");
_Static_assert(offsetof(struct ArrowArray, length) == 0, "Array.length");
_Static_assert(offsetof(struct ArrowArray, null_count) == 8, "Array.null_count");
_Static_assert(offsetof(struct ArrowArray, offset) == 16, "Array.offset");
_Static_assert(offsetof(struct ArrowArray, n_buffers) == 24, "Array.n_buffers");
_Static_assert(offsetof(struct ArrowArray, n_children) == 32, "Array.n_children");
_Static_assert(offsetof(struct ArrowArray, buffers) == 40, "Array.buffers");
_Static_assert(offsetof(struct ArrowArray, children) == 48, "Array.children");
_Static_assert(offsetof(struct ArrowArray, dictionary) == 56, "Array.dictionary");
_Static_assert(offsetof(struct ArrowArray, release) == 64, "Array.release");
_Static_assert(offsetof(struct ArrowArray, private_data) == 72, "Array.data");

_Static_assert(sizeof(struct ArrowArrayStream) == 40, "Stream size");
_Static_assert(_Alignof(struct ArrowArrayStream) == 8, "Stream align");
_Static_assert(offsetof(struct ArrowArrayStream, get_schema) == 0, "Stream.get_schema");
_Static_assert(offsetof(struct ArrowArrayStream, get_next) == 8, "Stream.get_next");
_Static_assert(offsetof(struct ArrowArrayStream, get_last_error) == 16,
               "Stream.get_last_error");
_Static_assert(offsetof(struct ArrowArrayStream, release) == 24, "Stream.release");
_Static_assert(offsetof(struct ArrowArrayStream, private_data) == 32, "Stream.data");

_Static_assert(ADBC_STATUS_OK == 0, "OK");
_Static_assert(ADBC_STATUS_UNKNOWN == 1, "UNKNOWN");
_Static_assert(ADBC_STATUS_NOT_IMPLEMENTED == 2, "NOT_IMPLEMENTED");
_Static_assert(ADBC_STATUS_NOT_FOUND == 3, "NOT_FOUND");
_Static_assert(ADBC_STATUS_ALREADY_EXISTS == 4, "ALREADY_EXISTS");
_Static_assert(ADBC_STATUS_INVALID_ARGUMENT == 5, "INVALID_ARGUMENT");
_Static_assert(ADBC_STATUS_INVALID_STATE == 6, "INVALID_STATE");
_Static_assert(ADBC_STATUS_INVALID_DATA == 7, "INVALID_DATA");
_Static_assert(ADBC_STATUS_INTEGRITY == 8, "INTEGRITY");
_Static_assert(ADBC_STATUS_INTERNAL == 9, "INTERNAL");
_Static_assert(ADBC_STATUS_IO == 10, "IO");
_Static_assert(ADBC_STATUS_CANCELLED == 11, "CANCELLED");
_Static_assert(ADBC_STATUS_TIMEOUT == 12, "TIMEOUT");
_Static_assert(ADBC_STATUS_UNAUTHENTICATED == 13, "UNAUTHENTICATED");
_Static_assert(ADBC_STATUS_UNAUTHORIZED == 14, "UNAUTHORIZED");

// Use nanoarrow's append API independently of the bridge's export path.
static void test_import(void) {
  struct ArrowSchema schema;
  ArrowSchemaInit(&schema);
  assert(!ArrowSchemaSetTypeStruct(&schema, 1));
  assert(!ArrowSchemaSetType(schema.children[0], NANOARROW_TYPE_STRING));
  struct ArrowArray batch;
  assert(!ArrowArrayInitFromSchema(&batch, &schema, NULL));
  assert(!ArrowArrayStartAppending(&batch));
  struct ArrowArray* child = batch.children[0];
  for (int i = 0; i < 4; i++) {
    assert(!ArrowArrayAppendString(child, ArrowCharView("abc")));
    assert(!ArrowArrayFinishElement(&batch));
  }
  assert(!ArrowArrayFinishBuildingDefault(&batch, NULL));
  assert(blood_adbc_validate(&schema, &batch));
  const void* original = child->buffers[1];
  uint8_t unaligned[21];
  memcpy(unaligned + 1, original, 20);
  child->buffers[1] = unaligned + 1;
  child->offset = batch.offset = 1;
  child->length = 3;
  batch.length = 2;
  assert(blood_adbc_validate(&schema, &batch));
  int32_t offsets[3];
  assert(blood_adbc_column(&schema, &batch, 0, 1, (void*)offsets, 12) == 12);
  assert(offsets[0] == 0 && offsets[1] == 3 && offsets[2] == 6);
  uint8_t bytes[6];
  assert(blood_adbc_column(&schema, &batch, 0, 2, bytes, 6) == 6);
  assert(!memcmp(bytes, "abcabc", 6));
  int32_t invalid[] = {-1, 2};
  for (int i = 0; i < 2; i++) {
    memcpy(unaligned + 9, invalid + i, 4);
    assert(!blood_adbc_validate(&schema, &batch));
  }
  child->buffers[1] = original;
#define REJECT(field, value)                       \
  do {                                             \
    __typeof__(field) saved = field;               \
    field = value;                                 \
    assert(!blood_adbc_validate(&schema, &batch)); \
    field = saved;                                 \
  } while (0)
  REJECT(schema.format, "i");
  REJECT(schema.n_children, -1);
  REJECT(schema.children[0], NULL);
  REJECT(schema.children[0]->dictionary, &schema);
  REJECT(batch.n_buffers, 0);
  REJECT(batch.length, -1);
  REJECT(batch.offset, INT64_MAX);
  REJECT(batch.null_count, 1);
  REJECT(child->length, 1);
  REJECT(child->n_buffers, 2);
  REJECT(child->buffers[1], NULL);
  REJECT(child->buffers[2], NULL);
  REJECT(child->dictionary, child);
  REJECT(child->release, NULL);
  REJECT(child->null_count, -2);
  uint8_t validity = 0;
  child->buffers[0] = &validity;
  child->null_count = -1;
  assert(blood_adbc_validate(&schema, &batch));
  schema.children[0]->flags = 0;
  assert(!blood_adbc_validate(&schema, &batch));
  child->buffers[0] = NULL;
  ArrowArrayRelease(&batch);
  ArrowSchemaRelease(&schema);
}

static void test_export(void) {
  struct ArrowSchema schema = {0};
  struct ArrowArray array = {0};
  assert(!blood_adbc_init_schema(&schema, 1));
  assert(blood_adbc_set_field(&schema, 0, "a\0b", 3, "l", false) == EINVAL);
  blood_adbc_release_schema(&schema);
  assert(!blood_adbc_init_schema(&schema, 1));
  assert(!blood_adbc_set_field(&schema, 0, "n", 1, "l", false));
  assert(!blood_adbc_init_array(&array, &schema, 2));
  int64_t values[] = {INT64_MIN, INT64_MAX};
  assert(!blood_adbc_set_column(&array, 0, 0, NULL, 0, values, sizeof(values), NULL, 0));
  assert(!blood_adbc_finish(&array));
  struct ArrowArrayView view;
  assert(!ArrowArrayViewInitFromSchema(&view, &schema, NULL));
  assert(!ArrowArrayViewSetArray(&view, &array, NULL));
  assert(!ArrowArrayViewValidate(&view, NANOARROW_VALIDATION_LEVEL_FULL, NULL));
  assert(ArrowArrayViewGetIntUnsafe(view.children[0], 0) == INT64_MIN);
  assert(ArrowArrayViewGetIntUnsafe(view.children[0], 1) == INT64_MAX);
  ArrowArrayViewReset(&view);
  blood_adbc_release_array(&array);
  blood_adbc_release_schema(&schema);
}

struct Fixture {
  int selection;
  int reads;
  int arrays;
  int schemas;
  int streams;
  struct AdbcError error;
};

static void release_array(struct ArrowArray* array) {
  ((struct Fixture*)array->private_data)->arrays++;
  array->release = NULL;
}

static void release_schema(struct ArrowSchema* schema) {
  ((struct Fixture*)schema->private_data)->schemas++;
  schema->release = NULL;
}

static void release_stream(struct ArrowArrayStream* stream) {
  struct Fixture* f = stream->private_data;
  f->streams++;
  f->error.message = NULL;
  stream->release = NULL;
}

static int get_schema(struct ArrowArrayStream* stream, struct ArrowSchema* out) {
  struct Fixture* f = stream->private_data;
  if (f->reads == 4) return EIO;
  *out =
      (struct ArrowSchema){.format = "+s", .release = release_schema, .private_data = f};
  return 0;
}

static int get_next(struct ArrowArrayStream* stream, struct ArrowArray* out) {
  struct Fixture* f = stream->private_data;
  static const void* buffers[] = {NULL};
  switch (f->reads++) {
    case 2:
      out->release = NULL;
      return 0;
    case 3:
      return EIO;
    default:
      *out = (struct ArrowArray){.length = f->reads - 1,
                                 .n_buffers = 1,
                                 .buffers = buffers,
                                 .release = release_array,
                                 .private_data = f};
      return 0;
  }
}

static const char* last_error(struct ArrowArrayStream* stream) {
  return ((struct Fixture*)stream->private_data)->error.message;
}

static const struct AdbcError* diagnostic(struct ArrowArrayStream* stream,
                                          uint8_t* status) {
  *status = ADBC_STATUS_IO;
  return &((struct Fixture*)stream->private_data)->error;
}

static int detail_count(const struct AdbcError* error) {
  return error->private_data ? 1 : 0;
}

static struct AdbcErrorDetail detail(const struct AdbcError* error, int index) {
  assert(error->private_data && !index);
  return (struct AdbcErrorDetail){"key", (const uint8_t*)"x\0y", 3};
}

static uint8_t info(struct AdbcConnection* conn, const uint32_t* codes, size_t count,
                    struct ArrowArrayStream* out, struct AdbcError* error) {
  struct Fixture* f = conn->private_data;
  assert(!error);
  assert((codes != NULL) == (f->selection != 0));
  assert(count == (f->selection == 2));
  if (count) assert(*codes == 42);
  *out = (struct ArrowArrayStream){get_schema, get_next, last_error, release_stream, f};
  return ADBC_STATUS_OK;
}

static uint8_t objects(struct AdbcConnection* conn, int depth, const char* catalog,
                       const char* schema, const char* table, const char** types,
                       const char* column, struct ArrowArrayStream* out,
                       struct AdbcError* error) {
  struct Fixture* f = conn->private_data;
  assert(!depth && !catalog && !schema && !table && !column && !error && out);
  assert((types != NULL) == (f->selection != 0));
  if (f->selection == 1) assert(!types[0]);
  if (f->selection == 2)
    assert(!strcmp(types[0], "a") && !strcmp(types[1], "b") && !types[2]);
  return ADBC_STATUS_NOT_IMPLEMENTED;
}

static void test_stream(void) {
  struct AdbcDriver driver = {.ConnectionGetInfo = info,
                              .ConnectionGetObjects = objects,
                              .ErrorFromArrayStream = diagnostic,
                              .ErrorGetDetailCount = detail_count,
                              .ErrorGetDetail = detail};
  struct Fixture f = {.error = ADBC_ERROR_INIT};
  f.error.private_data = &f;
  struct AdbcConnection conn = {&f, &driver};
  struct ArrowArrayStream stream = {0};
  uint32_t code = 42;
  for (f.selection = 0; f.selection < 3; f.selection++) {
    assert(blood_adbc_objects(&conn, 0, NULL, NULL, NULL, f.selection != 0, "a\0b",
                              f.selection == 2 ? 4 : 0, NULL, &stream,
                              NULL) == ADBC_STATUS_NOT_IMPLEMENTED);
    assert(!blood_adbc_info(&conn, !f.selection, &code, f.selection == 2, &stream, NULL));
    if (f.selection < 2) blood_adbc_release_stream(&stream);
  }
  struct ArrowSchema schema = {0};
  struct ArrowArray batch = {0};
  for (int i = 0; i < 3; i++) {
    assert(!blood_adbc_schema(&stream, &schema));
    assert(!blood_adbc_next(&stream, &batch));
    if (i == 2)
      assert(!batch.release);
    else
      assert(blood_adbc_validate(&schema, &batch) && batch.length == i);
    blood_adbc_release_array(&batch);
    blood_adbc_release_schema(&schema);
  }
  f.error.message = "failed";
  assert(blood_adbc_next(&stream, &batch) == EIO);
  char message[6], key[3], value[3];
  assert(blood_adbc_stream_error(&stream, message, sizeof(message)) == 6);
  struct AdbcError borrowed;
  uint8_t status;
  assert(blood_adbc_stream_diagnostic(&stream, &status, &borrowed));
  assert(status == ADBC_STATUS_IO);
  assert(blood_adbc_detail(&borrowed, 0, true, key, 3) == 3);
  assert(blood_adbc_detail(&borrowed, 0, false, value, 3) == 3);
  assert(blood_adbc_schema(&stream, &schema) == EIO);
  blood_adbc_release_stream(&stream);
  blood_adbc_release_stream(&stream);
  assert(f.arrays == 2 && f.schemas == 3 && f.streams == 3);
  assert(!memcmp(message, "failed", 6) && !memcmp(key, "key", 3) &&
         !memcmp(value, "x\0y", 3));
}

static void release_parts(struct AdbcPartitions* parts) { parts->release = NULL; }

// A driver may move one or both inputs before returning an error. Unwind
// only those callbacks which still belong to the caller, as bind_batch does.
static uint8_t bind_inputs(struct AdbcStatement* stmt, struct ArrowArray* array,
                           struct ArrowSchema* schema, struct AdbcError* error) {
  struct Fixture* f = stmt->private_data;
  assert(!error);
  if (f->selection >= 1) {
    struct ArrowArray moved;
    ArrowArrayMove(array, &moved);
    ArrowArrayRelease(&moved);
  }
  if (f->selection >= 2) {
    struct ArrowSchema moved;
    ArrowSchemaMove(schema, &moved);
    ArrowSchemaRelease(&moved);
  }
  return f->selection == 3 ? ADBC_STATUS_OK : ADBC_STATUS_INVALID_DATA;
}

static void test_bind(void) {
  struct AdbcDriver driver = {.StatementBind = bind_inputs};
  struct Fixture f = {0};
  struct AdbcStatement stmt = {&f, &driver};
  for (int i = 0; i < 4; i++) {
    f.selection = i;
    struct ArrowSchema schema = {.release = release_schema, .private_data = &f};
    struct ArrowArray array = {.release = release_array, .private_data = &f};
    assert(AdbcStatementBind(&stmt, &array, &schema, NULL) ==
           (i == 3 ? ADBC_STATUS_OK : ADBC_STATUS_INVALID_DATA));
    blood_adbc_release_array(&array);
    blood_adbc_release_schema(&schema);
    assert(f.arrays == i + 1 && f.schemas == i + 1);
  }
}

int main(void) {
  test_bind();
  test_import();
  test_export();
  test_stream();
  const uint8_t* data[] = {(const uint8_t*)"a\0b"};
  size_t lengths[] = {3};
  struct AdbcPartitions parts = {1, data, lengths, NULL, release_parts};
  uint8_t dst[4] = {99, 99, 99, 99};
  assert(blood_adbc_partition(&parts, 1, dst, 4) == SIZE_MAX);
  assert(blood_adbc_partition(&parts, 0, dst, 2) == 3 && dst[0] == 99);
  assert(blood_adbc_partition(&parts, 0, dst, 3) == 3 && !memcmp(dst, "a\0b", 3) &&
         dst[3] == 99);
  blood_adbc_release_partitions(&parts);
  return 0;
}
