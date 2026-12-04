/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.parquet;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.io.IOException;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.Files;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.types.Types;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestParquetMissingFieldIds {
  @TempDir private File tempDir;

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void optionalStructWithoutIdIsNull(boolean nested) throws IOException {
    Schema expected = expectedSchema(nested, false);
    Record row = read(writeFile(nested), expected);

    assertThat(row.getField("id")).isEqualTo(7);
    Record parent = nested ? (Record) row.getField("outer") : row;
    assertThat(parent.getField("data")).isNull();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void requiredStructWithoutIdIsMissing(boolean nested) throws IOException {
    Schema expected = expectedSchema(nested, true);
    File file = writeFile(nested);

    assertThatThrownBy(() -> read(file, expected))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Missing required field: data");
  }

  private static Schema expectedSchema(boolean nested, boolean required) {
    Types.StructType data = Types.StructType.of(optional(2, "value", Types.IntegerType.get()));
    Types.NestedField field = required ? required(1, "data", data) : optional(1, "data", data);
    return new Schema(
        required(3, "id", Types.IntegerType.get()),
        nested ? optional(4, "outer", Types.StructType.of(field)) : field);
  }

  private File writeFile(boolean nested) throws IOException {
    String data = "optional group data { optional int32 value = 2; }";
    MessageType fileSchema =
        MessageTypeParser.parseMessageType(
            "message test { required int32 id = 3; "
                + (nested ? "optional group outer = 4 { " + data + " }" : data)
                + " }");
    File file = new File(tempDir, "data.parquet");
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(new Path(file.toURI())).withType(fileSchema).build()) {
      Group row = new SimpleGroupFactory(fileSchema).newGroup().append("id", 7);
      Group parent = nested ? row.addGroup("outer") : row;
      parent.addGroup("data").append("value", 42);
      writer.write(row);
    }

    return file;
  }

  private static Record read(File file, Schema expected) throws IOException {
    try (CloseableIterable<Record> reader =
        Parquet.read(Files.localInput(file))
            .project(expected)
            .withNameMapping(MappingUtil.create(expected))
            .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(expected, fileSchema))
            .build()) {
      return Iterables.getOnlyElement(reader).copy();
    }
  }
}
