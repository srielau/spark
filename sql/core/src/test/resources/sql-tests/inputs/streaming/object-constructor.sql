--SET spark.sql.objectType.enabled=true
--SET spark.sql.caseSensitive=false
--SET spark.sql.ansi.enabled=true

DROP TABLE IF EXISTS streaming_sql_object_constructor_source;
DROP TABLE IF EXISTS streaming_sql_object_constructor_sink;

CREATE TABLE streaming_sql_object_constructor_source (id INT) USING parquet;
INSERT INTO streaming_sql_object_constructor_source VALUES (1), (2);
CREATE TABLE streaming_sql_object_constructor_sink (id INT, shape STRING) USING parquet;

CREATE FLOW streaming_sql_object_constructor_flow AS
INSERT INTO streaming_sql_object_constructor_sink BY NAME
SELECT id, typeof(object('id', id)) AS shape
FROM STREAM(streaming_sql_object_constructor_source);

REFRESH FLOW streaming_sql_object_constructor_flow;
SELECT * FROM streaming_sql_object_constructor_sink ORDER BY id;

-- ADD FIELDS executes on streaming input and preserves retained attributes.
DROP TABLE IF EXISTS streaming_sql_object_add_fields_sink;
CREATE TABLE streaming_sql_object_add_fields_sink
  (id INT, original INT, added INT) USING parquet;
CREATE FLOW streaming_sql_object_add_fields_flow AS
INSERT INTO streaming_sql_object_add_fields_sink BY NAME
SELECT
  id,
  CAST(object('id', id) AS OBJECT<added INT, id INT> ADD FIELDS).id AS original,
  CAST(object('id', id) AS OBJECT<added INT, id INT> ADD FIELDS).added AS added
FROM STREAM(streaming_sql_object_constructor_source);
REFRESH FLOW streaming_sql_object_add_fields_flow;
SELECT * FROM streaming_sql_object_add_fields_sink ORDER BY id;
DROP TABLE streaming_sql_object_add_fields_sink;

-- RENAME FIELDS executes positionally on streaming input.
DROP TABLE IF EXISTS streaming_sql_object_rename_fields_sink;
CREATE TABLE streaming_sql_object_rename_fields_sink
  (id INT, renamed INT) USING parquet;
CREATE FLOW streaming_sql_object_rename_fields_flow AS
INSERT INTO streaming_sql_object_rename_fields_sink BY NAME
SELECT
  id,
  CAST(object('source', id) AS OBJECT<renamed INT> RENAME FIELDS).renamed AS renamed
FROM STREAM(streaming_sql_object_constructor_source);
REFRESH FLOW streaming_sql_object_rename_fields_flow;
SELECT * FROM streaming_sql_object_rename_fields_sink ORDER BY id;
DROP TABLE streaming_sql_object_rename_fields_sink;

-- STRING and JSON conversions execute on streaming OBJECT values.
DROP TABLE IF EXISTS streaming_sql_object_string_json_sink;
CREATE TABLE streaming_sql_object_string_json_sink
  (id INT, rendered STRING, json STRING, parsed INT, parsed_type STRING,
   variant_json STRING, variant_parsed INT, variant_type STRING) USING parquet;
CREATE FLOW streaming_sql_object_string_json_flow AS
INSERT INTO streaming_sql_object_string_json_sink BY NAME
SELECT
  id,
  CAST(object('id', id) AS STRING) AS rendered,
  to_json(object('id', id)) AS json,
  from_json(to_json(object('id', id)), 'OBJECT<id INT>').id AS parsed,
  typeof(from_json(to_json(object('id', id)), 'OBJECT<id INT>')) AS parsed_type,
  to_json(to_variant_object(object('id', id))) AS variant_json,
  CAST(to_variant_object(object('id', id)) AS OBJECT<id INT>).id AS variant_parsed,
  typeof(CAST(to_variant_object(object('id', id)) AS OBJECT<id INT>)) AS variant_type
FROM STREAM(streaming_sql_object_constructor_source);
REFRESH FLOW streaming_sql_object_string_json_flow;
SELECT * FROM streaming_sql_object_string_json_sink ORDER BY id;
DROP TABLE streaming_sql_object_string_json_sink;

-- Streaming joins can use constructed OBJECT keys.
DROP TABLE IF EXISTS streaming_sql_object_join_sink;
CREATE TABLE streaming_sql_object_join_sink (id INT, matched INT) USING parquet;
CREATE FLOW streaming_sql_object_join_flow AS
INSERT INTO streaming_sql_object_join_sink BY NAME
SELECT s.id, t.id AS matched
FROM STREAM(streaming_sql_object_constructor_source) s
JOIN streaming_sql_object_constructor_source t ON object('a', s.id) = object('a', t.id);
REFRESH FLOW streaming_sql_object_join_flow;
SELECT * FROM streaming_sql_object_join_sink ORDER BY id;
DROP TABLE streaming_sql_object_join_sink;

DROP TABLE streaming_sql_object_constructor_source;
DROP TABLE streaming_sql_object_constructor_sink;

SELECT typeof(object());
