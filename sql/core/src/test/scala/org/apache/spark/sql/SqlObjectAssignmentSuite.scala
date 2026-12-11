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

package org.apache.spark.sql

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.expressions.{Cast, CodegenObjectFactoryMode, Literal}
import org.apache.spark.sql.connector.catalog.InMemoryCatalog
import org.apache.spark.sql.connector.catalog.InMemoryRowLevelOperationTableCatalog
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{
  ArrayType, DoubleType, IntegerType, MapType, StringType, StructField, StructType}

class SqlObjectAssignmentSuite extends QueryTest with SharedSparkSession {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.testcat", classOf[InMemoryCatalog].getName)
    .set("spark.sql.catalog.rowcat", classOf[InMemoryRowLevelOperationTableCatalog].getName)

  private def withObjectAssignmentConf(caseSensitive: Boolean = false)(f: => Unit): Unit = {
    withSQLConf(
      SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
      SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString,
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> "ANSI")(f)
  }

  test("SPARK-62167: INSERT assigns OBJECT attributes positionally by name") {
    withObjectAssignmentConf() {
      withTable("testcat.t") {
        sql("CREATE TABLE testcat.t (o OBJECT<a BIGINT NOT NULL, b STRING NOT NULL>)")
        sql("INSERT INTO testcat.t SELECT object('a', 1L, 'b', 'exact')")
        sql("INSERT INTO testcat.t SELECT object('a', 2, 'b', 'widened')")
        checkAnswer(
          spark.table("testcat.t"),
          Seq(Row(Row(1L, "exact")), Row(Row(2L, "widened"))))
      }
    }
  }

  test("SPARK-62167: INSERT rejects incompatible OBJECT assignments") {
    withObjectAssignmentConf() {
      withTable("testcat.objects", "testcat.structs") {
        sql("CREATE TABLE testcat.objects " +
          "(o OBJECT<a BIGINT NOT NULL, b STRING NOT NULL>)")
        sql("CREATE TABLE testcat.structs (s STRUCT<a: BIGINT, b: STRING>)")

        Seq(
          "object('b', 1, 'a', 'x')",
          "object('renamed', 1, 'b', 'x')",
          "object('a', 1)",
          "object('a', array(1), 'b', 'x')",
          "object('a', CAST(NULL AS BIGINT), 'b', 'x')",
          "named_struct('a', 1L, 'b', 'x')").foreach { value =>
          intercept[AnalysisException] {
            sql(s"INSERT INTO testcat.objects SELECT $value")
          }
        }

        intercept[AnalysisException] {
          sql("INSERT INTO testcat.structs SELECT object('a', 1L, 'b', 'x')")
        }
      }
    }
  }

  test("SPARK-62167: OBJECT assignment uses the active resolver") {
    withTable("testcat.case_insensitive", "testcat.case_sensitive") {
      withObjectAssignmentConf(caseSensitive = false) {
        sql("CREATE TABLE testcat.case_insensitive (o OBJECT<A BIGINT NOT NULL>)")
        sql("INSERT INTO testcat.case_insensitive SELECT object('a', 1)")
        checkAnswer(spark.table("testcat.case_insensitive"), Row(Row(1L)))
      }

      withObjectAssignmentConf(caseSensitive = true) {
        sql("CREATE TABLE testcat.case_sensitive (o OBJECT<A BIGINT NOT NULL>)")
        intercept[AnalysisException] {
          sql("INSERT INTO testcat.case_sensitive SELECT object('a', 1)")
        }
      }
    }
  }

  test("SPARK-62167: INSERT assigns nested OBJECT values") {
    withObjectAssignmentConf() {
      Seq(CodegenObjectFactoryMode.CODEGEN_ONLY, CodegenObjectFactoryMode.NO_CODEGEN)
          .foreach { codegenMode =>
        withClue(s"codegenMode=$codegenMode: ") {
          withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode.toString) {
            withTable("testcat.nested") {
              sql(
                """CREATE TABLE testcat.nested (
                  |  a ARRAY<OBJECT<v BIGINT NOT NULL>>,
                  |  m MAP<STRING, OBJECT<v BIGINT NOT NULL>>,
                  |  s STRUCT<o: OBJECT<v BIGINT NOT NULL> NOT NULL>)
                  |""".stripMargin)
              sql(
                """INSERT INTO testcat.nested
                  |SELECT
                  |  array(object('v', CAST(id AS INT))),
                  |  map('k', object('v', CAST(id + 10 AS INT))),
                  |  named_struct('o', object('v', CAST(id + 20 AS INT)))
                  |FROM range(2)
                  |""".stripMargin)
              checkAnswer(
                spark.table("testcat.nested"),
                Seq(
                  Row(Seq(Row(0L)), Map("k" -> Row(10L)), Row(Row(20L))),
                  Row(Seq(Row(1L)), Map("k" -> Row(11L)), Row(Row(21L)))))
            }
          }
        }
      }

      withTable("testcat.nested_array", "testcat.nested_map", "testcat.nested_struct") {
        sql("CREATE TABLE testcat.nested_array (v ARRAY<OBJECT<a BIGINT NOT NULL>>)")
        sql("CREATE TABLE testcat.nested_map (v MAP<STRING, OBJECT<a BIGINT NOT NULL>>)")
        sql("CREATE TABLE testcat.nested_struct " +
          "(v STRUCT<o: OBJECT<a BIGINT NOT NULL> NOT NULL>)")

        Seq(
          "INSERT INTO testcat.nested_array SELECT array(object('renamed', 1))",
          "INSERT INTO testcat.nested_map SELECT map('k', object('a', array(1)))",
          "INSERT INTO testcat.nested_struct SELECT " +
            "named_struct('o', object('a', CAST(NULL AS INT)))").foreach { statement =>
          intercept[AnalysisException](sql(statement))
        }
      }
    }
  }

  test("SPARK-62167: ANSI INSERT preserves non-OBJECT complex assignment") {
    withObjectAssignmentConf() {
      Seq(
        ArrayType(DoubleType, containsNull = false) ->
          ArrayType(IntegerType, containsNull = false),
        MapType(DoubleType, StringType, valueContainsNull = false) ->
          MapType(IntegerType, StringType, valueContainsNull = false),
        StructType(Seq(StructField("v", DoubleType, nullable = false))) ->
          StructType(Seq(StructField("v", IntegerType, nullable = false)))).foreach {
          case (from, to) =>
            val cast = Cast(Literal.create(null, from), to, ansiEnabled = true)
            cast.setTagValue(Cast.BY_TABLE_INSERTION, ())
            cast.setTagValue(Cast.OBJECT_ASSIGNMENT, ())
            assert(cast.checkInputDataTypes().isSuccess, s"$from to $to")
        }
      }
    }

  test("SPARK-62167: UPDATE and MERGE reject OBJECT assignment casts") {
    withObjectAssignmentConf() {
      withTable("rowcat.t") {
        sql(
          """CREATE TABLE rowcat.t (
            |  id INT NOT NULL,
            |  o OBJECT<a BIGINT NOT NULL>,
            |  s STRUCT<o: OBJECT<a BIGINT NOT NULL> NOT NULL>,
            |  a ARRAY<OBJECT<a BIGINT NOT NULL>>,
            |  m MAP<STRING, OBJECT<a BIGINT NOT NULL>>)
            |""".stripMargin)

        Seq(
          "o" -> "object('a', 1)",
          "s" -> "named_struct('o', object('a', 1))",
          "a" -> "array(object('a', 1))",
          "m" -> "map('k', object('a', 1))").foreach { case (column, value) =>
          intercept[AnalysisException] {
            sql(s"UPDATE rowcat.t SET $column = $value")
          }
          intercept[AnalysisException] {
            sql(
              s"""MERGE INTO rowcat.t target
                 |USING (SELECT 1 AS id) source
                 |ON target.id = source.id
                 |WHEN MATCHED THEN UPDATE SET $column = $value
                 |""".stripMargin)
          }
        }

        sql(
          """MERGE INTO rowcat.t target
            |USING (SELECT 1 AS id) source
            |ON target.id = source.id
            |WHEN NOT MATCHED THEN INSERT (id, o, s, a, m) VALUES (
            |  source.id,
            |  object('a', 1),
            |  named_struct('o', object('a', 2)),
            |  array(object('a', 3)),
            |  map('k', object('a', 4)))
            |""".stripMargin)
        checkAnswer(
          spark.table("rowcat.t"),
          Row(1, Row(1L), Row(Row(2L)), Seq(Row(3L)), Map("k" -> Row(4L))))
      }
    }
  }
}
