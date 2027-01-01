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

#include <errno.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include "../c/include/arrow-adbc/adbc.h"

#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ != __ORDER_LITTLE_ENDIAN__
#error "Blood ADBC requires little-endian buffers"
#endif

_Static_assert(sizeof(void*) == 8, "Blood ADBC requires a 64-bit ABI");

AdbcStatusCode blood_adbc_update(struct AdbcStatement* statement, int64_t* rows,
                                 struct AdbcError* error) {
  return AdbcStatementExecuteQuery(statement, NULL, rows, error);
}

AdbcStatusCode blood_adbc_objects(struct AdbcConnection* connection, int depth,
                                  const char* catalog, const char* schema,
                                  const char* table, bool filter, const char* names,
                                  size_t length, const char* column,
                                  struct ArrowArrayStream* stream,
                                  struct AdbcError* error) {
  const char** types = NULL;
  if (filter) {
    if (length && names[length - 1]) return ADBC_STATUS_INVALID_ARGUMENT;
    size_t count = 0;
    for (size_t i = 0; i < length; i++) count += !names[i];
    if (count >= SIZE_MAX / sizeof(*types)) return ADBC_STATUS_INVALID_ARGUMENT;
    types = calloc(count + 1, sizeof(*types));
    if (!types) return ADBC_STATUS_INTERNAL;
    size_t j = 0;
    for (size_t i = 0; i < length; i++) {
      if (!i || !names[i - 1]) types[j++] = names + i;
    }
  }
  AdbcStatusCode status = AdbcConnectionGetObjects(connection, depth, catalog, schema,
                                                   table, types, column, stream, error);
  free(types);
  return status;
}

AdbcStatusCode blood_adbc_info(struct AdbcConnection* connection, bool all,
                               const uint32_t* codes, size_t count,
                               struct ArrowArrayStream* stream, struct AdbcError* error) {
  const uint32_t empty = 0;
  if (!count) codes = &empty;
  return AdbcConnectionGetInfo(connection, all ? NULL : codes, count, stream, error);
}

int blood_adbc_schema(struct ArrowArrayStream* stream, struct ArrowSchema* schema) {
  return stream->release && stream->get_schema ? stream->get_schema(stream, schema)
                                               : EINVAL;
}

int blood_adbc_next(struct ArrowArrayStream* stream, struct ArrowArray* array) {
  return stream->release && stream->get_next ? stream->get_next(stream, array) : EINVAL;
}

static size_t copy_bytes(const void* src, size_t size, void* dst, size_t capacity) {
  if (size > INT64_MAX || (size && !src)) return SIZE_MAX;
  if (size && size <= capacity) memcpy(dst, src, size);
  return size;
}

static size_t copy_string(const char* src, void* dst, size_t capacity) {
  return copy_bytes(src, src ? strlen(src) : 0, dst, capacity);
}

size_t blood_adbc_error(const struct AdbcError* error, void* dst, size_t capacity) {
  return copy_string(error->message, dst, capacity);
}

size_t blood_adbc_stream_error(struct ArrowArrayStream* stream, void* dst,
                               size_t capacity) {
  return copy_string(
      stream->release && stream->get_last_error ? stream->get_last_error(stream) : NULL,
      dst, capacity);
}

#define RELEASE(name, type)                            \
  void blood_adbc_release_##name(struct type* value) { \
    if (value->release) value->release(value);         \
    memset(value, 0, sizeof(*value));                  \
  }

RELEASE(array, ArrowArray)
RELEASE(schema, ArrowSchema)
RELEASE(stream, ArrowArrayStream)
RELEASE(partitions, AdbcPartitions)
void blood_adbc_release_error(struct AdbcError* error) {
  if (error->release) error->release(error);
  *error = ADBC_ERROR_INIT;
}

// Imported buffers have no allocation bounds. Trust their extent, but validate
// relationships before copying. Offset buffers need not be naturally aligned.
static int64_t read_offset(const void* buffer, size_t index, size_t width) {
  int64_t value = 0;
  memcpy(&value, (const uint8_t*)buffer + index * width, width);
  return width == 4 ? (int32_t)value : value;
}

static bool bit(const uint8_t* bitmap, size_t i) {
  return (bitmap[i / 8] >> (i % 8)) & 1;
}

static bool valid_array(const struct ArrowArray* a, int buffers, bool nullable,
                        bool null_type) {
  if (!a || !a->release || a->dictionary || a->length < 0 || a->offset < 0 ||
      a->offset > INT64_MAX / 8 - 1 - a->length || a->null_count < -1 ||
      a->null_count > a->length || a->n_buffers != buffers || (buffers && !a->buffers))
    return false;
  int64_t nulls = null_type ? a->length : 0;
  if (!null_type && a->buffers[0]) {
    for (int64_t i = 0; i < a->length; i++) nulls += !bit(a->buffers[0], a->offset + i);
  }
  return (nullable || !nulls) && (a->null_count == -1 || a->null_count == nulls);
}

// Zero width denotes a bitmap. The null type has no value buffer.
static int width_of(char format) {
  switch (format) {
    case 'b':
      return 0;
    case 'c':
    case 'C':
      return 1;
    case 's':
    case 'S':
      return 2;
    case 'i':
    case 'I':
    case 'f':
    case 'u':
    case 'z':
      return 4;
    default:
      return 8;
  }
}

bool blood_adbc_validate(const struct ArrowSchema* schema,
                         const struct ArrowArray* batch) {
  if (!schema->release || !schema->format || strcmp(schema->format, "+s") ||
      schema->dictionary || !valid_array(batch, 1, false, false) ||
      schema->n_children < 0 ||
      (uint64_t)schema->n_children > INT64_MAX / sizeof(struct ArrowArray) ||
      schema->n_children != batch->n_children ||
      (batch->n_children && (!schema->children || !batch->children)))
    return false;
  for (int64_t i = 0; i < batch->n_children; i++) {
    const struct ArrowSchema* f = schema->children[i];
    const struct ArrowArray* a = batch->children[i];
    if (!f || !f->release || f->dictionary || f->n_children || !f->format ||
        !*f->format || f->format[1] || !strchr("nbcCsSiIlLfguUzZ", *f->format))
      return false;
    char type = *f->format;
    bool binary = strchr("uzUZ", type) != NULL;
    int buffers = type == 'n' ? 0 : binary ? 3 : 2;
    if (!valid_array(a, buffers, f->flags & ARROW_FLAG_NULLABLE, type == 'n') ||
        a->n_children || a->length < batch->offset + batch->length)
      return false;
    if (type == 'n') continue;
    if (!a->buffers[1]) {
      if (a->length) return false;
      continue;
    }
    if (binary) {
      int64_t previous = 0;
      for (int64_t j = 0; j <= a->length; j++) {
        int64_t next = read_offset(a->buffers[1], a->offset + j, width_of(type));
        if (next < previous) return false;
        previous = next;
      }
      if (previous && !a->buffers[2]) return false;
    }
  }
  return true;
}

bool blood_adbc_nullable(const struct ArrowSchema* schema, size_t i) {
  return schema->children[i]->flags & ARROW_FLAG_NULLABLE;
}

// Only called for a validated pair. Buffer numbers follow the C Data layout.
size_t blood_adbc_column(const struct ArrowSchema* schema, const struct ArrowArray* batch,
                         size_t i, int buffer, uint8_t* dst, size_t capacity) {
  const struct ArrowArray* a = batch->children[i];
  size_t start = a->offset + batch->offset;
  size_t length = batch->length;
  char type = *schema->children[i]->format;
  size_t width = width_of(type);
  const uint8_t* src = a->buffers[buffer];
  if (!buffer || !width) {
    if (!src) return 0;
    size_t size = (length + 7) / 8;
    if (size && capacity >= size) {
      memset(dst, 0, size);
      for (size_t j = 0; j < length; j++) dst[j / 8] |= bit(src, start + j) << (j % 8);
    }
    return size;
  }
  if (!strchr("uzUZ", type)) {
    return length ? copy_bytes(src + start * width, length * width, dst, capacity) : 0;
  }
  const void* offsets = a->buffers[1];
  int64_t base = length ? read_offset(offsets, start, width) : 0;
  if (buffer == 2) {
    size_t size = length ? read_offset(offsets, start + length, width) - base : 0;
    return size ? copy_bytes(src + base, size, dst, capacity) : 0;
  }
  size_t size = (length + 1) * width;
  if (capacity >= size) {
    for (size_t j = 0; j <= length; j++) {
      int64_t value = length ? read_offset(offsets, start + j, width) - base : 0;
      memcpy(dst + j * width, &value, width);
    }
  }
  return size;
}

size_t blood_adbc_detail(const struct AdbcError* error, int index, bool key, void* dst,
                         size_t capacity) {
  if (index < 0 || index >= AdbcErrorGetDetailCount(error)) return SIZE_MAX;
  struct AdbcErrorDetail detail = AdbcErrorGetDetail(error, index);
  return key ? copy_string(detail.key, dst, capacity)
             : copy_bytes(detail.value, detail.value_length, dst, capacity);
}

bool blood_adbc_stream_diagnostic(struct ArrowArrayStream* stream, uint8_t* status,
                                  struct AdbcError* borrowed) {
  if (!stream->release) return false;
  const struct AdbcError* error = AdbcErrorFromArrayStream(stream, status);
  if (!error) return false;
  *borrowed = *error;
  return true;
}

// The input length must be the actual capacity of the Blood slice. A previous
// call may have returned a required size larger than that capacity.
#define OPTION_GETTER(name, type, suffix)                                      \
  AdbcStatusCode blood_adbc_##name(struct Adbc##type* handle, const char* key, \
                                   void* dst, size_t capacity, size_t* length, \
                                   struct AdbcError* error) {                  \
    uint8_t empty = 0;                                                         \
    if (!capacity) dst = &empty;                                               \
    *length = capacity;                                                        \
    return Adbc##type##GetOption##suffix(handle, key, dst, length, error);     \
  }

OPTION_GETTER(database_get_option, Database, )
OPTION_GETTER(database_get_option_bytes, Database, Bytes)
OPTION_GETTER(connection_get_option, Connection, )
OPTION_GETTER(connection_get_option_bytes, Connection, Bytes)
OPTION_GETTER(statement_get_option, Statement, )
OPTION_GETTER(statement_get_option_bytes, Statement, Bytes)

size_t blood_adbc_partition(const struct AdbcPartitions* parts, size_t i, void* dst,
                            size_t capacity) {
  if (!parts->release || !parts->partitions || !parts->partition_lengths ||
      i >= parts->num_partitions)
    return SIZE_MAX;
  return copy_bytes(parts->partitions[i], parts->partition_lengths[i], dst, capacity);
}

size_t blood_adbc_field(const struct ArrowSchema* schema, size_t i, bool format,
                        void* dst, size_t capacity) {
  if (!schema->release || schema->n_children < 0 || !schema->children ||
      i >= (size_t)schema->n_children || !schema->children[i] ||
      !schema->children[i]->release || !schema->children[i]->format)
    return SIZE_MAX;
  const struct ArrowSchema* field = schema->children[i];
  return copy_string(format ? field->format : field->name, dst, capacity);
}

// Build driver-owned C Data buffers using the same nanoarrow as the C drivers.
#include "../c/vendor/nanoarrow/nanoarrow.c"

int blood_adbc_init_schema(struct ArrowSchema* schema, size_t count) {
  if (count > INT64_MAX / sizeof(void*)) return EINVAL;
  ArrowSchemaInit(schema);
  return ArrowSchemaSetTypeStruct(schema, count);
}

int blood_adbc_set_field(struct ArrowSchema* schema, size_t i, const char* name,
                         size_t length, const char* format, bool nullable) {
  if (length >= INT64_MAX || (length && memchr(name, 0, length))) return EINVAL;
  struct ArrowSchema* field = schema->children[i];
  char* terminated = malloc(length + 1);
  if (!terminated) return ENOMEM;
  if (length) memcpy(terminated, name, length);
  terminated[length] = 0;
  int status = ArrowSchemaSetName(field, terminated);
  free(terminated);
  if (status) return status;
  field->flags = nullable ? ARROW_FLAG_NULLABLE : 0;
  return ArrowSchemaSetFormat(field, format);
}

int blood_adbc_init_array(struct ArrowArray* array, const struct ArrowSchema* schema,
                          size_t rows) {
  if (rows > INT64_MAX / 8 - 1) return EINVAL;
  // Reset the view even if constructing the array fails partway through.
  struct ArrowArrayView view;
  NANOARROW_RETURN_NOT_OK(ArrowArrayViewInitFromSchema(&view, schema, NULL));
  int status = ArrowArrayInitFromArrayView(array, &view, NULL);
  ArrowArrayViewReset(&view);
  if (status) return status;
  array->length = rows;
  array->null_count = 0;
  return 0;
}

int blood_adbc_set_column(struct ArrowArray* array, size_t i, size_t null_count,
                          const void* validity, size_t validity_size, const void* values,
                          size_t values_size, const void* data, size_t data_size) {
  if (null_count > (size_t)array->length || validity_size > INT64_MAX ||
      values_size > INT64_MAX || data_size > INT64_MAX)
    return EINVAL;
  struct ArrowArray* child = array->children[i];
  child->length = array->length;
  child->null_count = null_count;
  if (validity_size) {
    NANOARROW_RETURN_NOT_OK(
        ArrowBufferAppend(ArrowArrayBuffer(child, 0), validity, validity_size));
  }
  if (values_size) {
    NANOARROW_RETURN_NOT_OK(
        ArrowBufferAppend(ArrowArrayBuffer(child, 1), values, values_size));
  }
  if (data_size) {
    NANOARROW_RETURN_NOT_OK(
        ArrowBufferAppend(ArrowArrayBuffer(child, 2), data, data_size));
  }
  return 0;
}

int blood_adbc_finish(struct ArrowArray* array) {
  return ArrowArrayFinishBuilding(array, NANOARROW_VALIDATION_LEVEL_FULL, NULL);
}
