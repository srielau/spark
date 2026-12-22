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

import org.apache.spark.SparkException
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.MetadataBuilder

class SqlObjectTempViewSuite extends QueryTest with SharedSparkSession {

  test("SPARK-62183: SQL local temp views preserve OBJECT in both storage modes") {
    Seq(false, true).foreach { storeAnalyzedPlan =>
      withClue(s"storeAnalyzedPlan=$storeAnalyzedPlan: ") {
        withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> "false",
          SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> storeAnalyzedPlan.toString) {
          withTempView("object_sql_view", "scalar_sql_view") {
            val query =
              """SELECT
                |  object('outer', object('x', 1), 'empty', object()) AS original_object,
                |  7 AS original_scalar,
                |  object() AS original_empty,
                |  CAST(NULL AS OBJECT<a INT>) AS original_typed_null,
                |  object('a', CAST(NULL AS INT)) AS original_null_attribute
                |""".stripMargin
            val columnNames = Seq(
              "aliased_object",
              "scalar_alias",
              "empty_alias",
              "typed_null_alias",
              "null_attribute_alias")
            val expected = sql(query).toDF(columnNames: _*)

            sql(
              s"""CREATE OR REPLACE TEMPORARY VIEW object_sql_view
                 |(${columnNames.mkString(", ")}) AS
                 |$query
                 |""".stripMargin)

            val actual = spark.table("object_sql_view")
            assert(actual.schema === expected.schema)
            checkAnswer(actual, expected.collect().toSeq)
            assert(
              spark.sessionState.catalog.getRawTempView("object_sql_view").get.plan.isDefined ===
                storeAnalyzedPlan)
            checkAnswer(
              sql(
                """SELECT aliased_object.outer.x, typeof(aliased_object.empty),
                  |  empty_alias IS NULL, typed_null_alias IS NULL,
                  |  null_attribute_alias.a IS NULL, scalar_alias
                  |FROM object_sql_view
                  |""".stripMargin),
              Row(1, "object<>", false, true, true, 7))

            withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
              if (storeAnalyzedPlan) {
                checkAnswer(sql("SELECT aliased_object.outer.x FROM object_sql_view"), Row(1))
              } else {
                checkError(
                  exception = intercept[SparkException] {
                    sql("SELECT aliased_object.outer.x FROM object_sql_view")
                  },
                  condition = "FEATURE_NOT_ENABLED",
                  parameters = Map(
                    "featureName" -> "OBJECT type",
                    "configKey" -> SQLConf.OBJECT_TYPE_ENABLED.key,
                    "configValue" -> "true"))
              }
              checkError(
                exception = intercept[SparkException] {
                  sql("CREATE TEMPORARY VIEW disabled_object_view AS SELECT object('a', 1) o")
                },
                condition = "FEATURE_NOT_ENABLED",
                parameters = Map(
                  "featureName" -> "OBJECT type",
                  "configKey" -> SQLConf.OBJECT_TYPE_ENABLED.key,
                  "configValue" -> "true"))
              sql("CREATE OR REPLACE TEMPORARY VIEW scalar_sql_view AS SELECT 1 AS value")
              checkAnswer(spark.table("scalar_sql_view"), Row(1))
            }

            assert(!spark.newSession().catalog.tableExists("object_sql_view"))

            sql(
              s"""CREATE OR REPLACE TEMPORARY VIEW object_sql_view
                 |(${columnNames.mkString(", ")}) AS
                 |SELECT
                 |  object('outer', object('x', 2), 'empty', object()),
                 |  8,
                 |  object(),
                 |  CAST(NULL AS OBJECT<a INT>),
                 |  object('a', CAST(NULL AS INT))
                 |""".stripMargin)
            checkAnswer(
              sql("SELECT aliased_object.outer.x, scalar_alias FROM object_sql_view"),
              Row(2, 8))
            assert(spark.catalog.dropTempView("object_sql_view"))
            assert(!spark.catalog.tableExists("object_sql_view"))
          }
        }
      }
    }
  }

  test("SPARK-62183: Dataset local temp views preserve OBJECT schema and values") {
    withSQLConf(
      SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
      SQLConf.CASE_SENSITIVE.key -> "false",
      SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> "false") {
      withTempView("object_dataset_view") {
        val metadata = new MetadataBuilder().putString("source", "dataset").build()
        val columnNames = Seq(
          "aliased_object",
          "nested_object",
          "typed_null",
          "null_attribute",
          "scalar")
        val source = sql(
          """SELECT
            |  CAST(object('b', 'x', 'a', 1) AS OBJECT<a INT, b STRING>),
            |  object('nested', object('x', 2), 'empty', object()),
            |  CAST(NULL AS OBJECT<a INT>),
            |  object('a', CAST(NULL AS INT)),
            |  7
            |""".stripMargin)
          .toDF(columnNames: _*)
          .withMetadata("aliased_object", metadata)

        source.createOrReplaceTempView("object_dataset_view")

        val actual = spark.table("object_dataset_view")
        assert(actual.schema === source.schema)
        assert(actual.schema("aliased_object").metadata === metadata)
        assert(
          spark.sessionState.catalog.getRawTempView("object_dataset_view").get.plan.isDefined)
        checkAnswer(
          actual,
          Row(Row(1, "x"), Row(Row(2), Row()), null, Row(null), 7))
        checkAnswer(
          sql(
            """SELECT aliased_object.a, aliased_object.b, nested_object.nested.x,
              |  typeof(nested_object.empty), typed_null IS NULL,
              |  null_attribute.a IS NULL, scalar
              |FROM object_dataset_view
              |""".stripMargin),
          Row(1, "x", 2, "object<>", true, true, 7))

        val replacement = sql(
          """SELECT
            |  CAST(object('b', 'y', 'a', 3) AS OBJECT<a INT, b STRING>),
            |  object('nested', object('x', 4), 'empty', object()),
            |  CAST(NULL AS OBJECT<a INT>),
            |  object('a', CAST(NULL AS INT)),
            |  8
            |""".stripMargin)
          .toDF(columnNames: _*)
          .withMetadata("aliased_object", metadata)
        replacement.createOrReplaceTempView("object_dataset_view")

        assert(spark.table("object_dataset_view").schema === replacement.schema)
        checkAnswer(
          spark.table("object_dataset_view"),
          Row(Row(3, "y"), Row(Row(4), Row()), null, Row(null), 8))
      }
    }
  }
}
