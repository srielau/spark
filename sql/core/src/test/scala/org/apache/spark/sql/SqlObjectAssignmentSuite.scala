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
import org.apache.spark.sql.connector.catalog.InMemoryCatalog
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class SqlObjectAssignmentSuite extends QueryTest with SharedSparkSession {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.testcat", classOf[InMemoryCatalog].getName)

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
}
