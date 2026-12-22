--SET spark.sql.objectType.enabled=true
--SET spark.sql.caseSensitive=false
--SET spark.sql.catalog.testcat=org.apache.spark.sql.connector.catalog.InMemoryTableCatalog

-- ASSERT: empty OBJECT is allowed.
SELECT typeof(CAST(NULL AS OBJECT<>));

-- ASSERT ERROR: duplicate attributes, including case-insensitive matches, are rejected.
SELECT typeof(CAST(NULL AS OBJECT<a INT, a INT>));
SELECT typeof(CAST(NULL AS OBJECT<A INT, a INT>));
SELECT typeof(CAST(NULL AS ARRAY<OBJECT<A INT, a INT>>));

-- ASSERT ERROR: empty attribute names are rejected.
SELECT typeof(CAST(NULL AS OBJECT<`` INT>));

-- ASSERT: STRUCT still accepts duplicate and empty field names.
SELECT typeof(CAST(NULL AS STRUCT<A INT, a INT, `` INT>));

SET spark.sql.caseSensitive=true;

-- ASSERT: differently cased names are distinct under the case-sensitive resolver.
SELECT typeof(CAST(NULL AS OBJECT<A INT, a INT>));

-- ASSERT ERROR: exact duplicates and empty names are still rejected.
SELECT typeof(CAST(NULL AS OBJECT<a INT, a INT>));
SELECT typeof(CAST(NULL AS OBJECT<`` INT>));

-- ASSERT: OBJECT syntax is gated before attribute validation when disabled.
SET spark.sql.objectType.enabled=false;
SELECT typeof(CAST(NULL AS OBJECT<>));
SELECT typeof(CAST(NULL AS OBJECT<a INT, a INT>));

-- ASSERT: disabling OBJECT does not affect STRUCT.
SELECT typeof(CAST(NULL AS STRUCT<A INT, a INT, `` INT>));

-- Constructor forms preserve attribute order and independent value types.
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;

-- CTEs preserve OBJECT identity through projection, field access, aliases, and scalar siblings.
WITH direct AS (
  SELECT object('B', CAST(NULL AS STRING), 'nested', object('x', 1)) AS o, 7 AS scalar
)
SELECT typeof(o), o.B IS NULL, typeof(o.nested), o.nested.x, scalar FROM direct;

WITH aliased(renamed, scalar_alias) AS (
  SELECT CAST(object('b', 'x', 'A', 1) AS OBJECT<A INT, b STRING>), 9
)
SELECT typeof(renamed) AS object_type, renamed.A AS upper_a,
  renamed.b AS lower_b, scalar_alias AS n
FROM aliased;

-- Nested CTEs, CTEs defined from CTEs, and star expansion keep the same OBJECT output.
WITH first AS (
  SELECT object('outer', object('x', 1), 'empty', object()) AS o, 'scalar' AS s
),
second(second_o, second_s) AS (SELECT o, s FROM first),
third AS (SELECT second_o AS o, second_s AS s FROM second)
SELECT * FROM third;

-- Repeated references keep OBJECT values stable through CTE de-duplication and inlining.
WITH shared AS (
  SELECT object('a', id) AS o, id FROM VALUES (1), (2) AS source(id)
)
SELECT l.o.a AS left_a, r.o.a AS right_a
FROM shared l JOIN shared r ON l.id = r.id
ORDER BY left_a;

-- Empty, typed NULL, NULL-containing, and conditional OBJECT values survive the CTE boundary.
WITH nulls AS (
  SELECT object() AS empty,
    CAST(NULL AS OBJECT<a INT>) AS typed_null,
    object('a', CAST(NULL AS INT)) AS null_attribute,
    IF(true, object('a', 1), object('a', CAST(2 AS BIGINT))) AS conditional
)
SELECT typeof(empty), empty IS NULL,
  typeof(typed_null), typed_null IS NULL,
  null_attribute IS NULL, null_attribute.a IS NULL,
  typeof(conditional), conditional.a
FROM nulls;

-- Accepted by-name casts and field access remain available after the CTE boundary.
WITH cast_source AS (SELECT object('b', '2', 'a', '1') AS o)
SELECT CAST(o AS OBJECT<a INT, b INT>).a, CAST(o AS OBJECT<a INT, b INT>).b
FROM cast_source;

-- Invalid OBJECT operations retain their existing structured analysis errors after a CTE.
WITH invalid_access AS (SELECT object('a', 1) AS o)
SELECT o.missing FROM invalid_access;

WITH invalid_cast AS (SELECT object('a', 1) AS o)
SELECT CAST(o AS OBJECT<x INT>) FROM invalid_cast;

-- Existing CTE column-count and nested-scope shadowing behavior remains unchanged.
WITH wrong_degree(a, b) AS (SELECT object('a', 1))
SELECT * FROM wrong_degree;

WITH shadowed AS (SELECT object('a', 1) AS o),
resolved AS (
  WITH shadowed AS (SELECT object('a', 2) AS o)
  SELECT o FROM shadowed
)
SELECT o.a FROM resolved;

-- OBJECT creation stays feature-gated without affecting scalar CTEs.
SET spark.sql.objectType.enabled=false;
WITH disabled AS (SELECT object('a', 1) AS o)
SELECT * FROM disabled;

WITH scalar AS (SELECT 1 AS value)
SELECT * FROM scalar;

SET spark.sql.objectType.enabled=true;

-- Local temporary views preserve OBJECT identity in original-SQL mode.
SET spark.sql.legacy.storeAnalyzedPlanForView=false;
CREATE OR REPLACE TEMPORARY VIEW object_temp_sql (
  aliased_object, scalar_alias, empty_alias, typed_null_alias, null_attribute_alias) AS
SELECT object('outer', object('x', 1), 'empty', object()),
  7,
  object(),
  CAST(NULL AS OBJECT<a INT>),
  object('a', CAST(NULL AS INT));
SELECT *, typeof(aliased_object), aliased_object.outer.x, typeof(aliased_object.empty),
  typeof(empty_alias), empty_alias IS NULL,
  typeof(typed_null_alias), typed_null_alias IS NULL,
  null_attribute_alias IS NULL, null_attribute_alias.a IS NULL
FROM object_temp_sql;

-- Replacement keeps the ordinary local-temp-view behavior and the accepted OBJECT schema.
CREATE OR REPLACE TEMPORARY VIEW object_temp_sql (
  aliased_object, scalar_alias, empty_alias, typed_null_alias, null_attribute_alias) AS
SELECT object('outer', object('x', 2), 'empty', object()),
  8,
  object(),
  CAST(NULL AS OBJECT<a INT>),
  object('a', CAST(NULL AS INT));
SELECT aliased_object.outer.x, scalar_alias FROM object_temp_sql;

-- Invalid operations retain their existing structured errors through the view boundary.
SELECT aliased_object.missing FROM object_temp_sql;
SELECT CAST(aliased_object AS OBJECT<renamed INT>) FROM object_temp_sql;
DROP VIEW object_temp_sql;

-- Stored analyzed plans preserve OBJECT without reparsing SQL text.
SET spark.sql.legacy.storeAnalyzedPlanForView=true;
CREATE TEMPORARY VIEW object_temp_analyzed AS
SELECT IF(true, object('a', 1), object('a', CAST(2 AS BIGINT))) AS o;
SELECT typeof(o), o.a FROM object_temp_analyzed;
SET spark.sql.objectType.enabled=false;
SELECT typeof(o), o.a FROM object_temp_analyzed;
SET spark.sql.objectType.enabled=true;
DROP VIEW object_temp_analyzed;

-- Original-SQL views reparse with OBJECT gating; disabling OBJECT also blocks new construction.
SET spark.sql.legacy.storeAnalyzedPlanForView=false;
CREATE TEMPORARY VIEW object_temp_gate AS SELECT object('a', 1) AS o;
SET spark.sql.objectType.enabled=false;
SELECT typeof(o), o.a FROM object_temp_gate;
CREATE TEMPORARY VIEW object_temp_disabled AS SELECT object('a', 2) AS o;
CREATE TEMPORARY VIEW scalar_temp_disabled AS SELECT 1 AS value;
SELECT * FROM scalar_temp_disabled;
DROP VIEW object_temp_gate;
DROP VIEW scalar_temp_disabled;
SET spark.sql.objectType.enabled=true;

-- Session variables preserve OBJECT identity across declaration, assignment, and readback.
DECLARE OR REPLACE VARIABLE object_explicit OBJECT<a BIGINT, nested OBJECT<x BIGINT>>
  DEFAULT object('a', 1, 'nested', object('x', 2));
SELECT typeof(object_explicit), session.object_explicit.a,
  typeof(system.session.object_explicit.nested), object_explicit.nested.x;

DECLARE OR REPLACE VARIABLE object_typed_null OBJECT<a BIGINT>;
SELECT typeof(object_typed_null), object_typed_null IS NULL;
SET VARIABLE object_typed_null = object('a', 1);
SELECT typeof(object_typed_null), object_typed_null.a;
SET VARIABLE object_typed_null = NULL;
SELECT typeof(object_typed_null), object_typed_null IS NULL;

DECLARE OR REPLACE VARIABLE object_default_null OBJECT<a BIGINT> DEFAULT NULL;
SELECT typeof(object_default_null), object_default_null IS NULL;

DECLARE OR REPLACE VARIABLE object_resolved_null OBJECT<a BIGINT>
  DEFAULT IF(true, NULL, NULL);
SELECT typeof(object_resolved_null), object_resolved_null IS NULL;

DECLARE OR REPLACE VARIABLE object_inferred = object(
  'outer', object('x', 1),
  'empty', object(),
  'nullable', object('x', CAST(NULL AS INT)));
SELECT typeof(object_inferred), typeof(object_inferred.outer),
  typeof(object_inferred.empty), object_inferred.nullable IS NOT NULL,
  object_inferred.nullable.x IS NULL;

DECLARE OR REPLACE VARIABLE object_conditional OBJECT<a BIGINT>;
SET VAR object_conditional =
  IF(true, object('a', 1), object('a', CAST(2 AS BIGINT)));
SELECT typeof(object_conditional), object_conditional.a;

DECLARE OR REPLACE VARIABLE object_empty OBJECT<> DEFAULT object();
SELECT typeof(object_empty), object_empty IS NULL;

DECLARE OR REPLACE VARIABLE object_multi_a OBJECT<a BIGINT> DEFAULT object('a', 0);
DECLARE OR REPLACE VARIABLE object_multi_b OBJECT<b STRING> DEFAULT object('b', 'old');
SET VARIABLE object_multi_a = object('a', 1), object_multi_b = object('b', 'new');
SELECT object_multi_a.a, object_multi_b.b;

DECLARE OR REPLACE VARIABLE object_replace OBJECT<a INT> DEFAULT object('a', 1);
DECLARE OR REPLACE VARIABLE object_replace OBJECT<b STRING> DEFAULT object('b', 'x');
SELECT typeof(object_replace), object_replace.b;

-- OBJECT variable assignment is name-checked, positional, and kind-preserving.
DECLARE OR REPLACE VARIABLE object_target OBJECT<a BIGINT, b STRING>
  DEFAULT object('a', 0, 'b', 'ok');
SET VARIABLE object_target = object('b', 'bad', 'a', 1);
SET VARIABLE object_target = object('renamed', 1, 'b', 'bad');
SET VARIABLE object_target = object('a', array(1), 'b', 'bad');
SET VARIABLE object_target = named_struct('a', 1, 'b', 'bad');

DECLARE OR REPLACE VARIABLE struct_target STRUCT<a: BIGINT> = named_struct('a', 0);
SET VARIABLE struct_target = object('a', 1);

DECLARE OR REPLACE VARIABLE object_default_reordered OBJECT<a BIGINT, b STRING>
  DEFAULT object('b', 'bad', 'a', 1);
DECLARE OR REPLACE VARIABLE object_default_struct OBJECT<a BIGINT>
  DEFAULT named_struct('a', 1);

-- OBJECT creation remains feature-gated without changing ordinary variables.
SET spark.sql.objectType.enabled=false;
DECLARE OR REPLACE VARIABLE object_disabled OBJECT<a INT>;
DECLARE OR REPLACE VARIABLE object_disabled_default = object('a', 1);
DECLARE OR REPLACE VARIABLE object_disabled_inferred = object_inferred;
DECLARE OR REPLACE VARIABLE scalar_enabled INT DEFAULT 1;
SET VARIABLE scalar_enabled = 2;
SELECT scalar_enabled;
DROP TEMPORARY VARIABLE scalar_enabled;
SET spark.sql.objectType.enabled=true;

DROP TEMPORARY VARIABLE object_explicit;
DROP TEMPORARY VARIABLE object_typed_null;
DROP TEMPORARY VARIABLE object_default_null;
DROP TEMPORARY VARIABLE object_resolved_null;
DROP TEMPORARY VARIABLE object_inferred;
DROP TEMPORARY VARIABLE object_conditional;
DROP TEMPORARY VARIABLE object_empty;
DROP TEMPORARY VARIABLE object_multi_a;
DROP TEMPORARY VARIABLE object_multi_b;
DROP TEMPORARY VARIABLE object_replace;
DROP TEMPORARY VARIABLE object_target;
DROP TEMPORARY VARIABLE struct_target;

-- OBJECT uses STRUCT rendering for STRING and STRUCT semantics for JSON text (SPARK-62174).
SELECT CAST(object('a', 1, 'b', 'x') AS STRING);
SELECT CAST(object('n', object('x', 1), 'v', CAST(NULL AS STRING)) AS STRING);
SELECT CAST(object() AS STRING);
SELECT CAST(CAST(NULL AS OBJECT<a INT>) AS STRING);
SELECT CAST(named_struct('a', 1, 'b', 'x') AS STRING);

SELECT to_json(object('a', 1, 'b', 'x'));
SELECT to_json(object(
  'o', object('x', 1),
  'a', array(CAST(object('x', 2) AS OBJECT<x INT>), CAST(NULL AS OBJECT<x INT>)),
  'm', map('k', object('x', 3)),
  's', named_struct('o', object('x', 4))));
SELECT to_json(object('empty', object(), 'null', CAST(NULL AS OBJECT<x INT>)));
SELECT to_json(CAST(NULL AS OBJECT<a INT>));
SELECT to_json(named_struct('a', 1, 'b', 'x'));

SELECT from_json('{"a":1,"b":"x"}', 'OBJECT<a INT, b STRING>');
SELECT from_json('{"b":"x","a":1}', 'OBJECT<a INT, b STRING>');
SELECT from_json('{"a":1}', 'OBJECT<a INT, b STRING>');
SELECT from_json('{"a":1,"b":"x","c":true}', 'OBJECT<a INT, b STRING>');
SELECT from_json('{"n":{"x":1}}', 'OBJECT<n OBJECT<x INT>>');
SELECT from_json('{"a":null}', 'OBJECT<a INT>');
SELECT from_json(CAST(NULL AS STRING), 'OBJECT<a INT>');
SELECT from_json('{', 'OBJECT<a INT>');
SELECT from_json('{', 'OBJECT<a INT>', map('mode', 'FAILFAST'));
SELECT from_json('{"d":"31/12/2026"}', 'OBJECT<d DATE>',
  map('dateFormat', 'dd/MM/yyyy'));
SELECT from_json('{"a":1}', 'STRUCT<a: INT>');

SELECT from_json(to_json(object('a', 1, 'n', object('x', 2))),
  'OBJECT<a INT, n OBJECT<x INT>>');
SELECT typeof(from_json(to_json(object('a', 1)), 'OBJECT<a INT>'));

-- ASSERT ERROR: direct STRING-to-OBJECT CAST remains unsupported.
SELECT CAST('{"a":1}' AS OBJECT<a INT>);
SET spark.sql.ansi.enabled=true;
SELECT typeof(object('a', 1, 'b', 2.0));
SELECT object('a', 1, 'b', 2);
SELECT object(1 AS a, 2 AS b);
SELECT typeof(object());
SELECT object();
SELECT object(concat('A', 'b'), 1, 'nested', object('x', 2));
SELECT typeof(object('s', named_struct('x', 1)));
SELECT object('a', CAST(NULL AS INT), 'b', 2);

-- ASSERT ERROR: names must be non-null, nonempty, foldable strings and unique.
SELECT object('a');
SELECT object(1, 2);
SELECT object(NULL, 1);
SELECT object(CAST(NULL AS STRING), 1);
SELECT object('', 1);
SELECT object('a', 1, 'a', 2);
SELECT object('A', 1, 'a', 2);
SELECT object(1 AS A, 2 AS a);
SELECT object(1 AS ``);
SELECT object(k, 1) FROM VALUES ('a') AS t(k);

-- ASSERT ERROR: alias and alternating forms cannot be mixed.
SELECT object('a', 1 AS b);
SELECT object(1 AS a, 2);
SELECT object(1 AS (a, b));
SELECT object(*);
SELECT object(a => 1);

SET spark.sql.caseSensitive=true;
SELECT typeof(object('A', 1, 'a', 2));
SELECT object(1 AS A, 2 AS a);

-- ASSERT: both forms and the empty constructor are gated, but STRUCT remains unchanged.
SET spark.sql.objectType.enabled=false;
SELECT object('a', 1);
SELECT object(1 AS a);
SELECT object();
SELECT struct(1 AS a, 2 AS b);
SELECT named_struct('a', 1, 'b', 2);

-- OBJECT_PICK projects source attributes in key order and preserves OBJECT identity.
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
SELECT object_pick(object('a', 1, 'b', 'x'), 'b', 'a');
SELECT typeof(object_pick(object('a', 1, 'b', 'x'), 'b', 'a'));
SELECT typeof(object_pick(object('Camel', 1, 'b', 2), 'camel'));
SELECT object_pick(
  object('a', CAST(NULL AS INT), 'nested', object('x', 2)), 'nested', 'a');
SELECT object_pick(CAST(NULL AS OBJECT<a INT, b STRING>), 'b');
SELECT object_pick(IF(true, object('a', 1, 'b', 2), object('a', 3L, 'b', 4)), 'a');
SELECT object_pick(object('a', 1, 'b', 2), 'a').a;

-- ASSERT ERROR: at least one key is required.
SELECT object_pick(object('a', 1));

-- ASSERT ERROR: keys must resolve once, be unique, and be nonempty foldable strings.
SELECT object_pick(object('a', 1), 'missing');
SELECT object_pick(object('a', 1), 'a', 'A');
SELECT object_pick(object('a', 1), k) FROM VALUES ('a') AS t(k);
SELECT object_pick(object('a', 1), NULL);
SELECT object_pick(object('a', 1), '');
SELECT object_pick(object('a', 1), 1);

-- ASSERT ERROR: the first argument must be OBJECT.
SELECT object_pick(named_struct('a', 1), 'a');

SET spark.sql.caseSensitive=true;
SELECT object_pick(object('A', 1, 'a', 2), 'a', 'A');
-- ASSERT ERROR: differently cased keys do not resolve in case-sensitive mode.
SELECT object_pick(object('a', 1), 'A');

-- ASSERT ERROR: OBJECT_PICK is feature gated even when its input is not OBJECT.
SET spark.sql.objectType.enabled=false;
SELECT object_pick(named_struct('a', 1), 'a');

-- OBJECT_DELETE removes source attributes while preserving remaining source order and identity.
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
SELECT object_delete(object('a', 1, 'b', 'x', 'c', 3, 'd', 4), 'c', 'a');
SELECT typeof(object_delete(object('a', 1, 'b', 'x', 'c', 3, 'd', 4), 'c', 'a'));
SELECT typeof(object_delete(object('Camel', 1, 'b', 2), 'camel'));
SELECT object_delete(
  object('a', CAST(NULL AS INT), 'nested', object('x', 2), 'tail', 3), 'tail');
SELECT object_delete(CAST(NULL AS OBJECT<a INT, b STRING>), 'b');
SELECT object_delete(IF(true, object('a', 1, 'b', 2), object('a', 3L, 'b', 4)), 'b');
SELECT object_delete(object('a', 1, 'b', 2), 'b').a;
SELECT object_delete(object('a', 1, 'b', 2), 'a', 'b');
SELECT typeof(object_delete(object('a', 1, 'b', 2), 'a', 'b'));

-- ASSERT ERROR: at least one key is required.
SELECT object_delete(object('a', 1));

-- ASSERT ERROR: keys must resolve once, be unique, and be nonempty foldable strings.
SELECT object_delete(object('a', 1), 'missing');
SELECT object_delete(object('a', 1), 'a', 'A');
SELECT object_delete(object('a', 1), k) FROM VALUES ('a') AS t(k);
SELECT object_delete(object('a', 1), NULL);
SELECT object_delete(object('a', 1), '');
SELECT object_delete(object('a', 1), 1);

-- ASSERT ERROR: the first argument must be OBJECT.
SELECT object_delete(named_struct('a', 1), 'a');

SET spark.sql.caseSensitive=true;
SELECT object_delete(object('A', 1, 'a', 2), 'a', 'A');
-- ASSERT ERROR: differently cased keys do not resolve in case-sensitive mode.
SELECT object_delete(object('a', 1), 'A');

-- ASSERT ERROR: OBJECT_DELETE is feature gated even when its input is not OBJECT.
SET spark.sql.objectType.enabled=false;
SELECT object_delete(named_struct('a', 1), 'a');

-- OBJECT_APPEND appends new attributes and updates existing attributes in place.
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
SELECT object_append(object('a', 1, 'b', 'x'), 'c', 2L);
SELECT typeof(object_append(object('a', 1, 'b', 'x'), concat('C', 'amel'), 2.0));
SELECT object_append(object(), 'a', 1);
SELECT typeof(object_append(object(), 'a', CAST(NULL AS INT)));
SELECT object_append(object('a', 1, 'nested', object('x', 2)), 'b', CAST(NULL AS STRING));
SELECT object_append(CAST(NULL AS OBJECT<a INT, b STRING>), 'c', 3);
SELECT object_append(object('a', 1, 'b', 'x'), 'A', 9L, true);
SELECT typeof(object_append(object('a', 1, 'b', 'x'), 'A', 9L, true));
SELECT object_append(object('a', 1, 'b', 'x'), 'a', CAST(NULL AS INT), true);
SELECT typeof(object_append(
  CAST(object('a', 1, 'b', 'x', 'nested', object('x', 2))
    AS OBJECT<a INT NOT NULL, b STRING, nested OBJECT<x INT>>),
  'a', 9, true));
SELECT object_append(object('Camel', 1, 'tail', 2), 'camel', 3, true);

-- ASSERT ERROR: existing attributes require updateFlag=true.
SELECT object_append(object('a', 1), 'a', 2);
SELECT object_append(object('a', 1), 'a', 2, false);

-- ASSERT ERROR: replacement values must cast to the existing attribute type.
SELECT object_append(object('a', 1), 'a', array(2), true);

-- ASSERT ERROR: exactly three or four arguments are required.
SELECT object_append(object('a', 1), 'b');
SELECT object_append(object('a', 1), 'b', 2, false, true);

-- ASSERT ERROR: the first argument must be OBJECT.
SELECT object_append(named_struct('a', 1), 'b', 2);

-- ASSERT ERROR: keys must be non-null, nonempty foldable strings.
SELECT object_append(object('a', 1), k, 2) FROM VALUES ('b') AS t(k);
SELECT object_append(object('a', 1), NULL, 2);
SELECT object_append(object('a', 1), '', 2);
SELECT object_append(object('a', 1), 1, 2);

-- ASSERT ERROR: updateFlag must be a non-null foldable BOOLEAN.
SELECT object_append(object('a', 1), 'a', 2, f) FROM VALUES (true) AS t(f);
SELECT object_append(object('a', 1), 'a', 2, NULL);
SELECT object_append(object('a', 1), 'a', 2, 1);
SELECT object_append(object('a', 1), 'a', 2, rand() > 0.5);

SET spark.sql.caseSensitive=true;
SELECT object_append(object('Camel', 1), 'camel', 2, true);
SELECT object_append(object('Camel', 1), 'Camel', 2, true);

-- ASSERT ERROR: OBJECT_APPEND is feature gated even when its input is not OBJECT.
SET spark.sql.objectType.enabled=false;
SELECT object_append(named_struct('a', 1), 'b', 2);

-- Field access reads OBJECT attributes as STRUCT fields.
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
SELECT object('a', 1, 'b', 'x').a;
SELECT object('a', 1, 'b', 'x').B;
SELECT object('a', 1, 'b', 'x').`b`;
SELECT object('n', object('x', 2)).n.x;
SELECT typeof(object('n', object('x', 2)).n);
SELECT o.a, t.o.n.x FROM (SELECT object('a', v, 'n', object('x', v + 1)) AS o
  FROM VALUES (1) AS s(v)) AS t;
SELECT CAST(NULL AS OBJECT<a INT>).a;
SELECT object('a', CAST(NULL AS INT)).a;

-- Field access through generators and lambdas keeps the OBJECT whole.
SELECT c.o.a, c.t FROM (SELECT array(named_struct('o', object('a', 1, 'b', 'x'), 't', 10)) AS arr)
  LATERAL VIEW explode(arr) g AS c;
SELECT e.a FROM (SELECT array(object('a', 1), object('a', 2)) AS objs)
  LATERAL VIEW explode(objs) g AS e;
SELECT transform(arr, x -> x.o.a), transform(arr, x -> x.o)
  FROM (SELECT array(named_struct('o', object('a', 1, 'b', 'x'))) AS arr);

-- ASSERT ERROR: a nested field of an OBJECT cannot be excluded, but the whole column can.
SELECT * EXCEPT (o.a) FROM (SELECT object('a', 1, 'b', 2) AS o);
SELECT * EXCEPT (o) FROM (SELECT 1 AS id, object('a', 1, 'b', 2) AS o);

-- ASSERT ERROR: collection-wide field access is not supported on ARRAY<OBJECT>.
SELECT array(object('a', 1)).a;

-- ASSERT ERROR: missing fields and non-string extraction keys are rejected.
SELECT object('a', 1).missing;
SELECT object('a', 1)[0];

-- Field names are case-sensitive under the case-sensitive resolver.
SET spark.sql.caseSensitive=true;
SELECT object('A', 1, 'a', 2).A, object('A', 1, 'a', 2).a;
-- ASSERT ERROR: differently cased field is not found.
SELECT object('a', 1).A;

-- ASSERT: STRUCT field access is unchanged.
SET spark.sql.caseSensitive=false;
SELECT named_struct('a', 1, 'b', 'x').B;

-- ASSERT: EXPLAIN displays OBJECT attributes in compact object<...> form, not struct<...>
-- or a JVM class name.
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
EXPLAIN SELECT object('firstname', 'a', 'lastname', 'b');
EXPLAIN SELECT typeof(CAST(NULL AS OBJECT<firstname STRING, lastname STRING>));
EXPLAIN SELECT object();
EXPLAIN SELECT object('n', object('x', 2));
EXPLAIN EXTENDED SELECT object('n', object('x', 2));

-- Equality compares OBJECT values whose attribute names match in order (SPARK-62160).
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
SET spark.sql.ansi.enabled=true;
SELECT object('a', 1, 'b', 2) = object('a', 1, 'b', 2);
SELECT object('a', 1, 'b', 2) = object('a', 1, 'b', 3);
SELECT object('a', 1, 'b', 2) <> object('a', 1, 'b', 3);
SELECT object('a', 1, 'b', 2) <=> object('a', 1, 'b', 2);
SELECT object('a', 1) <=> NULL;
SELECT object('a', 1) IS DISTINCT FROM object('a', 2);
SELECT object('a', 1) IS DISTINCT FROM object('a', 1);
SELECT object('a', 1) IS NOT DISTINCT FROM object('a', 1);
SELECT object('a', 1) IS NOT DISTINCT FROM object('a', 2);

-- Attribute names match under the case-insensitive resolver.
SELECT object('a', 1) = object('A', 1);
SET spark.sql.caseSensitive=true;
SELECT object('a', 1) = object('A', 1);
SET spark.sql.caseSensitive=false;

-- Corresponding attribute types coerce like STRUCT fields.
SELECT object('a', 1) = object('a', 1L);
SELECT object('a', 1) = object('a', CAST(NULL AS BIGINT));
SELECT object('a', CAST(NULL AS INT)) = object('a', CAST(NULL AS INT));
SELECT object('n', object('x', 1)) = object('n', object('x', 1));
SELECT object('n', object('x', 1)) = object('n', object('x', 2));
SELECT object() = object();
SELECT object() <=> CAST(NULL AS OBJECT<>);

-- Empty OBJECT and nonempty OBJECT are different types.
SELECT object() = object('a', 1);

-- ASSERT ERROR: name, order, and attribute-type mismatches fail analysis.
SELECT object('a', 1, 'b', 2) = object('a', 1, 'c', 2);
SELECT object('a', 1, 'b', 2) = object('b', 2, 'a', 1);
SELECT object('a', 1) = object('a', 'x');

-- ASSERT ERROR: OBJECT and STRUCT remain incompatible in equality.
SELECT object('a', 1) = named_struct('a', 1);

-- STRUCT equality remains positional and name-insensitive.
SELECT named_struct('a', 1) = named_struct('b', 1);
SELECT named_struct('a', 1, 'b', 2) = named_struct('b', 2, 'a', 1);
SELECT named_struct('a', CAST(NULL AS INT)) = named_struct('a', CAST(NULL AS INT));

-- Ordering compares OBJECT attributes lexicographically like STRUCT (SPARK-62161).
SELECT object('a', 1, 'b', 2) < object('a', 1, 'b', 3);
SELECT object('a', 1, 'b', 2) <= object('a', 1, 'b', 2);
SELECT object('a', 2, 'b', 0) > object('a', 1, 'b', 9);
SELECT object('a', 1, 'b', 2) >= object('a', 1, 'b', 3);
SELECT object('a', 1) < object('a', 2L);
SELECT object('a', CAST(NULL AS INT)) < object('a', 1);
SELECT object('a', 1) < CAST(NULL AS OBJECT<a INT>);
SELECT object('n', object('x', 1)) < object('n', object('x', 2));
SELECT object() <= object();
SELECT object('a', 1) < object('A', 2);

-- ASSERT ERROR: name, order, and non-orderable attribute mismatches fail analysis.
SELECT object('a', 1, 'b', 2) < object('a', 1, 'c', 2);
SELECT object('a', 1, 'b', 2) < object('b', 2, 'a', 1);
SELECT object('m', map('k', 1)) < object('m', map('k', 1));
SELECT object('a', 1) < named_struct('a', 1);

-- STRUCT ordering remains positional and name-insensitive.
SELECT named_struct('a', 1, 'b', 9) < named_struct('b', 2, 'a', 0);

-- ORDER BY an OBJECT sort key.
-- Rows (a, b): 1 -> (2, 'x'), 2 -> (1, 'y'), 3 -> (1, NULL), 4 -> NULL, 5 -> (NULL, 'z').
CREATE TEMPORARY VIEW object_rows AS
  SELECT id, IF(id = 4, NULL, object(
    'a', CAST(CASE id WHEN 1 THEN 2 WHEN 5 THEN NULL ELSE 1 END AS INT),
    'b', CASE id WHEN 1 THEN 'x' WHEN 2 THEN 'y' WHEN 5 THEN 'z' END)) AS o
  FROM range(1, 6);
SELECT id FROM object_rows ORDER BY o;
SELECT id FROM object_rows ORDER BY o ASC NULLS LAST;
SELECT id FROM object_rows ORDER BY o DESC;
SELECT id FROM object_rows ORDER BY o DESC NULLS FIRST;
SELECT id FROM object_rows WHERE o > object('a', 1, 'b', 'x') ORDER BY id;
SELECT id FROM (SELECT id, object('n', o) AS n FROM object_rows) ORDER BY n DESC NULLS LAST;

-- sort_array on OBJECT elements.
SELECT sort_array(array(object('a', 2), object('a', 1), NULL, object('a', 1)));
SELECT sort_array(array(object('a', 2), object('a', 1), NULL), false);
-- array_sort's default comparator is built from < and >, so it orders OBJECT elements too.
SELECT array_sort(array(object('a', 2), object('a', 1)));

-- min/max select OBJECT values with the accepted ordering semantics (SPARK-62165).
SELECT min(o), max(o) FROM object_rows;
SELECT id % 2 AS p, min(o), max(o) FROM object_rows GROUP BY 1 ORDER BY 1;
SELECT min(o), max(o) FROM VALUES
  (object('n', object('x', 2))),
  (object('n', object('x', 1))) AS t(o);
SELECT min(object()), max(object()) FROM range(2);
SELECT min(o), max(o) FROM
  (SELECT CAST(NULL AS OBJECT<a INT>) AS o FROM range(2));
SELECT min(o).s, min(o).n, max(o).s, max(o).n FROM (
  SELECT object(
    's', collate(CASE id WHEN 0 THEN 'b' WHEN 1 THEN 'A' ELSE 'a' END, 'UTF8_LCASE'),
    'n', CAST(CASE id WHEN 0 THEN 0 WHEN 1 THEN 2 ELSE 1 END AS INT)) AS o
  FROM range(3));
SELECT min(o).tag, max(o).tag FROM VALUES
  (object('z', -0.0D, 'n', double('NaN'), 'tag', 2)),
  (object('z', 0.0D, 'n', -double('NaN'), 'tag', 1)) AS t(o);

-- ASSERT ERROR: unsupported attributes fail analysis, and other ordered consumers stay disabled.
SELECT min(object('n', object('m', map('k', id)))) FROM range(1);
SELECT max(object('n', object('m', map('k', id)))) FROM range(1);
SELECT greatest(object('a', 2), object('a', 1));
SELECT least(object('a', 2), object('a', 1));
SELECT array_min(array(object('a', 2), object('a', 1)));
SELECT array_max(array(object('a', 2), object('a', 1)));
SELECT min_by(id, object('a', id)) FROM range(2);
SELECT max_by(id, object('a', id)) FROM range(2);

-- Window PARTITION BY uses OBJECT equality, hashing, and ordering semantics (SPARK-62164).
SELECT id, row_number() OVER (PARTITION BY o ORDER BY id) AS rn
FROM object_rows ORDER BY id;
SELECT id, row_number() OVER (PARTITION BY object('a', id % 2) ORDER BY id) AS rn
FROM range(4) ORDER BY id;
DROP VIEW object_rows;

-- GROUP BY and DISTINCT hash OBJECT attribute values in declared order (SPARK-62162).
-- Rows (a, b): 1, 3 -> (1, 'x'); 2 -> (1, NULL); 4 -> (2, 'x'); 5, 6 -> NULL; 7 -> (NULL, 'x').
CREATE TEMPORARY VIEW object_groups AS
  SELECT id, IF(id IN (5, 6), NULL, object(
    'a', CAST(CASE id WHEN 4 THEN 2 WHEN 7 THEN NULL ELSE 1 END AS INT),
    'b', IF(id = 2, NULL, 'x'))) AS o
  FROM range(1, 8);
SELECT o, count(*), sum(id) FROM object_groups GROUP BY o ORDER BY o;
SELECT o, id % 2 AS p, count(*) FROM object_groups GROUP BY o, id % 2 ORDER BY o, p;
SELECT DISTINCT o FROM object_groups ORDER BY o;
SELECT count(DISTINCT o) FROM object_groups;
SELECT object('n', o) AS n, count(*) FROM object_groups GROUP BY 1 ORDER BY 1;
SELECT o.a, count(*) FROM object_groups GROUP BY o ORDER BY o;
SELECT DISTINCT object('d', d) FROM VALUES (0.0D), (-0.0D), (double('NaN')), (-double('NaN')) t(d);
SELECT object(), count(*) FROM range(3) GROUP BY 1;
SELECT DISTINCT object() FROM range(3);
DROP VIEW object_groups;

-- ASSERT ERROR: an OBJECT with a MAP attribute is not a grouping or DISTINCT key.
SELECT count(*) FROM range(1) GROUP BY object('m', map('k', id));
SELECT count(*) FROM range(1) GROUP BY object('n', object('m', map('k', id)));
SELECT count(DISTINCT object('m', map('k', id))) FROM range(1);
SELECT DISTINCT object('m', map('k', id)) FROM range(1);

-- Equi-join on non-foldable OBJECT values, including null attributes and null OBJECTs.
SELECT /*+ BROADCAST(r) */ l.id, r.id FROM
  (SELECT id, IF(id = 2, NULL, object('a', IF(id = 1, NULL, id))) o FROM range(3)) l
JOIN
  (SELECT id, IF(id = 2, NULL, object('a', IF(id = 1, NULL, id))) o FROM range(3)) r
ON l.o = r.o ORDER BY l.id, r.id;
SELECT /*+ SHUFFLE_HASH(r) */ l.id, r.id FROM
  (SELECT id, IF(id = 2, NULL, object('a', IF(id = 1, NULL, id))) o FROM range(3)) l
JOIN
  (SELECT id, IF(id = 2, NULL, object('a', IF(id = 1, NULL, id))) o FROM range(3)) r
ON l.o <=> r.o ORDER BY l.id, r.id;

-- ASSERT ERROR: MAP attributes have no equality and cannot be join keys.
SELECT l.id FROM (SELECT id, object('m', map('k', id)) o FROM range(2)) l
JOIN (SELECT id, object('m', map('k', id)) o FROM range(2)) r ON l.o = r.o;

-- Set operations widen matching OBJECT attributes while preserving OBJECT identity.
SET spark.sql.caseSensitive=false;
SELECT o, typeof(o) FROM (
  SELECT object('a', 1, 'b', 'x') AS o
  UNION ALL
  SELECT object('a', 2, 'b', 'y') AS o) ORDER BY o.a;
SELECT o, typeof(o) FROM (
  SELECT object('a', 1) AS o
  UNION
  SELECT object('a', 1) AS o);

SELECT DISTINCT typeof(o) FROM (
  SELECT object('a', 1) AS o
  UNION ALL
  SELECT object('a', CAST(2 AS BIGINT)) AS o);
SELECT DISTINCT typeof(o) FROM (
  SELECT object('a', CAST(1 AS BIGINT)) AS o
  UNION ALL
  SELECT object('a', 2) AS o);
SELECT DISTINCT typeof(o) FROM (
  SELECT object('a', 1) AS o
  UNION ALL
  SELECT object('a', CAST(2 AS BIGINT)) AS o
  UNION ALL
  SELECT object('a', 3) AS o);

SET spark.sql.ansi.enabled=false;
SELECT typeof(o) FROM (
  SELECT object('a', TIMESTAMP '2020-01-01 00:00:00') AS o
  UNION
  SELECT object('a', 1) AS o
  UNION
  SELECT object('a', 'x') AS o);
SELECT typeof(o) FROM (
  SELECT object('a', TIMESTAMP '2020-01-01 00:00:00') AS o
  UNION
  SELECT object('a', 'x') AS o
  UNION
  SELECT object('a', 1) AS o);
SELECT typeof(o) FROM (
  SELECT object('a', 1) AS o
  UNION
  SELECT object('a', TIMESTAMP '2020-01-01 00:00:00') AS o
  UNION
  SELECT object('a', 'x') AS o);
SELECT typeof(o) FROM (
  SELECT object('a', 1) AS o
  UNION
  SELECT object('a', 'x') AS o
  UNION
  SELECT object('a', TIMESTAMP '2020-01-01 00:00:00') AS o);
SELECT typeof(o) FROM (
  SELECT object('a', 'x') AS o
  UNION
  SELECT object('a', TIMESTAMP '2020-01-01 00:00:00') AS o
  UNION
  SELECT object('a', 1) AS o);
SELECT typeof(o) FROM (
  SELECT object('a', 'x') AS o
  UNION
  SELECT object('a', 1) AS o
  UNION
  SELECT object('a', TIMESTAMP '2020-01-01 00:00:00') AS o);
SET spark.sql.ansi.enabled=true;

SELECT o, typeof(o) FROM (
  SELECT object('a', 1) AS o
  INTERSECT
  SELECT object('a', CAST(1 AS BIGINT)) AS o);
SELECT o, typeof(o) FROM (
  SELECT object('a', CAST(1 AS BIGINT)) AS o
  INTERSECT
  SELECT object('a', 1) AS o);
SELECT o, typeof(o) FROM (
  SELECT object('a', 1) AS o
  EXCEPT
  SELECT object('a', CAST(2 AS BIGINT)) AS o);
SELECT o, typeof(o) FROM (
  SELECT object('a', CAST(1 AS BIGINT)) AS o
  EXCEPT
  SELECT object('a', 2) AS o);

SELECT DISTINCT typeof(o) FROM (
  SELECT object('outer', object('a', 1)) AS o
  UNION ALL
  SELECT object('outer', object('a', CAST(2 AS BIGINT))) AS o);
SELECT DISTINCT typeof(o) FROM (
  SELECT object('A', 1) AS o
  UNION ALL
  SELECT object('a', CAST(2 AS BIGINT)) AS o);

-- Equivalent STRUCT set-operation widening remains unchanged.
SELECT DISTINCT typeof(s) FROM (
  SELECT named_struct('a', 1) AS s
  UNION ALL
  SELECT named_struct('a', CAST(2 AS BIGINT)) AS s);

-- ASSERT ERROR: OBJECT names must match positionally and degree must match.
SELECT object('a', 1) UNION ALL SELECT object('b', CAST(2 AS BIGINT));
SELECT object('a', 1, 'b', 2)
UNION ALL
SELECT object('b', CAST(3 AS BIGINT), 'a', 4);
SELECT object('a', 1) UNION ALL SELECT object('a', CAST(2 AS BIGINT), 'b', 3);

-- ASSERT ERROR: OBJECT does not implicitly mix with other complex kinds.
SELECT object('a', 1) UNION ALL SELECT named_struct('a', CAST(2 AS BIGINT));
SELECT object('a', 1) UNION ALL SELECT map('a', CAST(2 AS BIGINT));
SELECT object('a', 1) UNION ALL SELECT parse_json('{"a":2}');

SET spark.sql.caseSensitive=true;
-- ASSERT ERROR: resolver-incompatible spelling is rejected.
SELECT object('A', 1) UNION ALL SELECT object('a', CAST(2 AS BIGINT));
SET spark.sql.caseSensitive=false;

-- Conditional expressions widen matching OBJECT attributes and preserve OBJECT identity.
SELECT o, typeof(o) FROM (
  SELECT coalesce(object('a', 1), object('a', CAST(2 AS BIGINT))) AS o);
SELECT o, typeof(o) FROM (
  SELECT coalesce(object('a', CAST(1 AS BIGINT)), object('a', 2)) AS o);
SELECT o, typeof(o) FROM (
  SELECT coalesce(NULL, object('a', 1), object('a', CAST(2 AS BIGINT))) AS o);
SELECT o, typeof(o) FROM (
  SELECT IF(true, object('a', 1), object('a', CAST(2 AS BIGINT))) AS o);
SELECT o, typeof(o) FROM (
  SELECT IF(false, object('a', CAST(1 AS BIGINT)), object('a', 2)) AS o);
SELECT o, typeof(o) FROM (
  SELECT CASE WHEN true THEN object('a', 1)
    WHEN false THEN NULL ELSE object('a', CAST(2 AS BIGINT)) END AS o);
SELECT o, typeof(o) FROM (
  SELECT CASE 1 WHEN 1 THEN object('a', CAST(1 AS BIGINT))
    WHEN 2 THEN NULL ELSE object('a', 2) END AS o);
SELECT typeof(coalesce(
  object('outer', object('a', 1)),
  object('outer', object('a', CAST(2 AS BIGINT)))));
SELECT typeof(coalesce(
  array(object('a', 1)),
  array(object('a', CAST(2 AS BIGINT)))));
SELECT typeof(coalesce(
  map('k', object('a', 1)),
  map('k', object('a', CAST(2 AS BIGINT)))));
SELECT typeof(IF(true, object('A', 1), object('a', CAST(2 AS BIGINT))));

SET spark.sql.ansi.enabled=false;
SELECT typeof(coalesce(
  object('a', TIMESTAMP '2020-01-01 00:00:00'),
  object('a', 1),
  object('a', 'x')));
SELECT typeof(coalesce(
  object('a', 'x'),
  object('a', 1),
  object('a', TIMESTAMP '2020-01-01 00:00:00')));
SELECT typeof(CASE WHEN true THEN object('a', TIMESTAMP '2020-01-01 00:00:00')
  WHEN false THEN object('a', 1) ELSE object('a', 'x') END);
SELECT typeof(CASE 1 WHEN 1 THEN object('a', 'x')
  WHEN 2 THEN object('a', 1)
  ELSE object('a', TIMESTAMP '2020-01-01 00:00:00') END);
SET spark.sql.ansi.enabled=true;

-- Equivalent STRUCT conditional widening remains unchanged.
SELECT typeof(coalesce(named_struct('a', 1), named_struct('a', CAST(2 AS BIGINT))));

-- ASSERT ERROR: OBJECT names must match positionally and degree must match.
SELECT coalesce(object('a', 1), object('b', CAST(2 AS BIGINT)));
SELECT IF(true,
  object('a', 1, 'b', 2),
  object('b', CAST(3 AS BIGINT), 'a', 4));
SELECT CASE WHEN true THEN object('a', 1)
  ELSE object('a', CAST(2 AS BIGINT), 'b', 3) END;

-- ASSERT ERROR: OBJECT does not implicitly mix with other complex kinds.
SELECT coalesce(object('a', 1), named_struct('a', CAST(2 AS BIGINT)));
SELECT IF(true, object('a', 1), map('a', CAST(2 AS BIGINT)));
SELECT CASE WHEN true THEN object('a', 1) ELSE parse_json('{"a":2}') END;

SET spark.sql.caseSensitive=true;
-- ASSERT ERROR: resolver-incompatible spelling is rejected.
SELECT IF(true, object('A', 1), object('a', CAST(2 AS BIGINT)));
SET spark.sql.caseSensitive=false;

-- Explicit OBJECT casts match names and cast values with ordinary explicit rules.
SELECT CAST(object('a', '1', 'b', 2) AS OBJECT<a INT, b BIGINT>);
SELECT CAST(object('n', object('x', '3')) AS OBJECT<n OBJECT<x INT>>);
SELECT CAST(object('a', CAST(NULL AS STRING)) AS OBJECT<a INT>);
SELECT CAST(CAST(NULL AS OBJECT<a STRING>) AS OBJECT<a INT>);
SELECT CAST(object('a', '1', 'b', '2') AS OBJECT<b INT, a INT>);
SELECT CAST(
  object('outer', object('x', '3', 'y', CAST(NULL AS STRING)))
  AS OBJECT<outer OBJECT<y INT, x INT>>);
SELECT CAST(CAST(NULL AS OBJECT<a STRING, b STRING>) AS OBJECT<b INT, a INT>);
SELECT CAST(object('A', '1', 'b', '2') AS OBJECT<B INT, a INT>);

-- Explicit STRUCT-to-OBJECT casts match names; OBJECT-to-STRUCT casts are positional.
SELECT CAST(named_struct('a', '1', 'b', '2') AS OBJECT<a INT, b INT>);
SELECT CAST(named_struct('a', '1', 'b', '2') AS OBJECT<b INT, a INT>);
SELECT CAST(
  named_struct('outer', named_struct('x', '3', 'y', CAST(NULL AS STRING)))
  AS OBJECT<outer OBJECT<y INT, x INT>>);
SELECT CAST(CAST(NULL AS STRUCT<a: STRING>) AS OBJECT<a INT>);
SELECT CAST(object('a', '1', 'b', '2') AS STRUCT<a: INT, b: INT>);
SELECT CAST(object('a', '1', 'b', '2') AS STRUCT<x: INT, y: INT>);
SELECT CAST(
  object('outer', object('x', '3', 'y', CAST(NULL AS STRING)))
  AS STRUCT<renamed: STRUCT<first: INT, second: INT>>);
SELECT CAST(
  CAST(named_struct('a', '1', 'b', '2') AS OBJECT<a INT, b INT>)
  AS STRUCT<a: BIGINT, b: BIGINT>);

-- OBJECT follows existing STRUCT conversion support for VARIANT.
SELECT to_json(to_variant_object(object(
  'a', 1,
  'nested', object('x', 2),
  'array', array(CAST(object('x', 3) AS OBJECT<x INT>),
    CAST(NULL AS OBJECT<x INT>)),
  'map', map('k', object('x', 4)),
  'struct', named_struct('o', object('x', 5)),
  'null', CAST(NULL AS STRING))));
SELECT to_json(to_variant_object(object()));
SELECT to_json(to_variant_object(CAST(NULL AS OBJECT<a INT>)));
SELECT to_json(variant_from_arrays(array('o'), array(object('a', 1))));
SELECT to_json(variant_from_entries(array(named_struct('k', 'o', 'v', object('a', 1)))));

SELECT CAST(
  parse_json('{"a":1,"b":"x","nested":{"y":2},"extra":true}')
  AS OBJECT<b STRING, a INT, nested OBJECT<y INT>, missing INT>);
SELECT typeof(CAST(parse_json('{"a":1}') AS OBJECT<a INT>));
SELECT variant_get(parse_json('{"a":1,"extra":true}'), '$',
  'OBJECT<a INT, missing INT>');
SELECT TRY_CAST(parse_json('{"a":"bad","b":"x"}') AS OBJECT<a INT, b STRING>);
SELECT TRY_CAST(parse_json('[]') AS OBJECT<a INT>);

-- ASSERT ERROR: ordinary incompatible casts and unsupported OBJECT-to-VARIANT remain rejected.
SELECT CAST(parse_json('{"a":"bad"}') AS OBJECT<a INT>);
SELECT CAST(object('a', 1) AS VARIANT);
SELECT CAST(array(object('a', 1)) AS VARIANT);

-- ASSERT ERROR: Q13 keeps both OBJECT/MAP directions unsupported, including nested casts.
SELECT CAST(object('a', 1) AS MAP<STRING, INT>);
SELECT CAST(map('a', 1) AS OBJECT<a INT>);
SELECT CAST(array(object('a', 1)) AS ARRAY<MAP<STRING, INT>>);
SELECT CAST(array(map('a', 1)) AS ARRAY<OBJECT<a INT>>);

-- ADD FIELDS preserves by-name OBJECT mapping and fills nullable target-only attributes with NULL.
SELECT CAST(object('a', '1', 'b', '2') AS OBJECT<c STRING, b INT, a INT> ADD FIELDS);
SELECT CAST(named_struct('a', '1', 'b', '2')
  AS OBJECT<c INT, b INT, a INT> ADD FIELDS);
SELECT CAST(
  object('outer', named_struct('x', '3'))
  AS OBJECT<outer OBJECT<y INT, x INT>, z INT> ADD FIELDS);
SELECT CAST(CAST(NULL AS OBJECT<a STRING>) AS OBJECT<b INT, a INT> ADD FIELDS);

-- TRY_CAST preserves the OBJECT shape and nulls only failing attributes.
SELECT TRY_CAST(object('a', 'bad', 'b', '2') AS OBJECT<a INT, b INT>);
SELECT TRY_CAST(object('a', 'bad', 'b', '2') AS OBJECT<b INT, a INT>);
SELECT TRY_CAST(named_struct('a', 'bad', 'b', '2') AS OBJECT<b INT, a INT>);
SELECT TRY_CAST(object('a', 'bad', 'b', '2') AS STRUCT<x: INT, y: INT>);
SELECT TRY_CAST(
  object('outer', object('x', 'bad', 'y', '2'))
  AS OBJECT<outer STRUCT<first: INT, second: INT>>);
SELECT TRY_CAST(object('a', 'bad', 'b', 'also bad') AS OBJECT<a INT, b INT>);
SELECT TRY_CAST(object('a', CAST(NULL AS STRING)) AS OBJECT<a INT>);
SELECT TRY_CAST(CAST(NULL AS OBJECT<a STRING>) AS OBJECT<a INT>);

-- ASSERT ERROR: ordinary CAST failures, renamed, degree-mismatched, incompatible, implicit,
-- and nullable-producing TRY casts into NOT NULL attributes.
SELECT CAST(object('a', 'bad') AS OBJECT<a INT>);
SELECT CAST(object('a', '1', 'b', '2') AS OBJECT<a INT, c INT>);
SELECT CAST(object('a', '1') AS OBJECT<a INT, b INT>);
SELECT CAST(object('a', array(1)) AS OBJECT<a INT>);
SELECT CAST(named_struct('a', '1', 'b', '2') AS OBJECT<a INT, c INT>);
SELECT CAST(named_struct('a', '1') AS OBJECT<a INT, b INT>);
SELECT CAST(named_struct('a', array(1)) AS OBJECT<a INT>);
SELECT CAST(object('a', '1') AS STRUCT<a: INT, b: INT>);
SELECT CAST(object('a', '1', 'b', array(1)) AS STRUCT<a: INT, b: INT>);
SELECT IF(true, named_struct('a', 1), object('a', 1));
SELECT TRY_CAST(named_struct('a', '1') AS OBJECT<b INT>);
SELECT TRY_CAST(object('a', '1') AS STRUCT<a: INT, b: INT>);
SELECT TRY_CAST(object('a', array(1)) AS STRUCT<a: INT>);
SELECT TRY_CAST(object('a', '1') AS OBJECT<a INT NOT NULL>);
SELECT CAST(object('a', '1', 'b', '2') AS OBJECT<a INT, c INT> ADD FIELDS);
SELECT CAST(object('a', '1') AS OBJECT<a INT, b INT NOT NULL> ADD FIELDS);
SELECT CAST(object('a', array(1)) AS OBJECT<a INT, b INT> ADD FIELDS);
SELECT TRY_CAST(object('a', '1') AS OBJECT<a INT, b INT> ADD FIELDS);
SELECT CAST(object('a', '1') AS STRUCT<a: INT, b: INT> ADD FIELDS);

SET spark.sql.caseSensitive=true;
SELECT CAST(object('A', '1', 'b', '2') AS OBJECT<B INT, a INT>);
SELECT CAST(named_struct('A', '1', 'b', '2') AS OBJECT<B INT, a INT>);
SELECT TRY_CAST(object('A', 'bad', 'b', '2') AS OBJECT<B INT, a INT>);
SELECT CAST(object('A', '1') AS OBJECT<a INT, b INT> ADD FIELDS);

-- RENAME FIELDS maps source ordinals to target ordinals and casts each value.
SELECT CAST(object('a', '1', 'b', '2') AS OBJECT<x INT, y INT> RENAME FIELDS);
SELECT CAST(object('a', '1', 'b', '2') AS OBJECT<b INT, a INT> RENAME FIELDS);
SELECT CAST(named_struct('left', '3', 'right', '4')
  AS OBJECT<x INT, y INT> RENAME FIELDS);
SELECT CAST(object() AS OBJECT<> RENAME FIELDS);
SELECT CAST(CAST(NULL AS OBJECT<a STRING>) AS OBJECT<x INT> RENAME FIELDS);
SELECT CAST(object('a', CAST(NULL AS STRING), 'b', '2')
  AS OBJECT<x INT, y INT> RENAME FIELDS);
SELECT CAST(object('outer', object('a', '5', 'b', '6'))
  AS OBJECT<renamed STRUCT<a: INT, b: INT>> RENAME FIELDS);
SELECT CAST(object('outer', named_struct('a', '7', 'b', '8'))
  AS OBJECT<renamed OBJECT<a INT, b INT>> RENAME FIELDS);
SELECT CAST(object('text', '1970-01-01 00:00:00')
  AS OBJECT<ts TIMESTAMP> RENAME FIELDS);

-- ASSERT ERROR: RENAME FIELDS requires equal degree, compatible child casts, an OBJECT target,
-- CAST rather than TRY_CAST, and no second modifier.
SELECT CAST(object('a', '1') AS OBJECT<x INT, y INT> RENAME FIELDS);
SELECT CAST(object('a', '1', 'b', '2') AS OBJECT<x INT> RENAME FIELDS);
SELECT CAST(object('a', array(1), 'b', '2') AS OBJECT<x INT, y INT> RENAME FIELDS);
SELECT CAST(1 AS OBJECT<x INT> RENAME FIELDS);
SELECT CAST(object('a', '1') AS STRUCT<x: INT> RENAME FIELDS);
SELECT TRY_CAST(object('a', '1') AS OBJECT<x INT> RENAME FIELDS);
SELECT CAST(object('a', '1') AS OBJECT<x INT> ADD FIELDS RENAME FIELDS);
SELECT CAST(object('a', '1') AS OBJECT<x INT> RENAME FIELDS ADD FIELDS);
SET spark.sql.caseSensitive=false;
SELECT CAST(named_struct('A', '1', 'b', '2') AS OBJECT<B INT, a INT>);
SELECT TRY_CAST(object('A', 'bad', 'b', '2') AS OBJECT<B INT, a INT>);
SELECT CAST(object('A', '1') AS OBJECT<a INT, b INT> ADD FIELDS);

-- Declared function returns use name-checked positional OBJECT assignment.
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
CREATE TEMPORARY FUNCTION object_return_exact()
  RETURNS OBJECT<a INT> RETURN object('A', 1);
SELECT object_return_exact();
DROP TEMPORARY FUNCTION object_return_exact;

CREATE TEMPORARY FUNCTION object_return_widen()
  RETURNS OBJECT<a BIGINT> RETURN object('A', 1);
SELECT object_return_widen();
DROP TEMPORARY FUNCTION object_return_widen;

-- Invocation preserves the declared type, values, aliases, nested/empty/NULL OBJECTs, scalar
-- parameters and siblings, and accepted child widening.
CREATE TEMPORARY FUNCTION object_return_invocation(id INT, label STRING)
  RETURNS OBJECT<a BIGINT, label STRING, nested OBJECT<x INT>, empty OBJECT<>,
    null_attribute INT>
  RETURN object(
    'A', id,
    'label', label,
    'nested', object('x', id + 1),
    'empty', object(),
    'null_attribute', CAST(NULL AS INT));
SELECT object_return_invocation(1, 'value') AS result, 7 AS sibling;
SELECT typeof(object_return_invocation(1, 'value')),
  object_return_invocation(1, 'value').a,
  object_return_invocation(1, 'value').label,
  typeof(object_return_invocation(1, 'value').nested),
  object_return_invocation(1, 'value').nested.x,
  typeof(object_return_invocation(1, 'value').empty),
  object_return_invocation(1, 'value').empty IS NULL,
  object_return_invocation(1, 'value').null_attribute IS NULL;
DROP TEMPORARY FUNCTION object_return_invocation;

CREATE TEMPORARY FUNCTION object_return_null()
  RETURNS OBJECT<a INT> RETURN CAST(NULL AS OBJECT<a INT>);
SELECT typeof(result), result IS NULL
FROM (SELECT object_return_null() AS result);
DROP TEMPORARY FUNCTION object_return_null;

-- Returned OBJECTs compose with conditionals, and replacement/drop keep their normal lifecycle.
CREATE TEMPORARY FUNCTION object_return_replace()
  RETURNS OBJECT<a INT> RETURN object('a', 1);
SELECT typeof(result), result.a
FROM (SELECT IF(true, object_return_replace(), object('a', 2)) AS result);
CREATE OR REPLACE TEMPORARY FUNCTION object_return_replace()
  RETURNS OBJECT<b STRING> RETURN object('b', 'replaced');
SELECT typeof(object_return_replace()), object_return_replace().b;
DROP TEMPORARY FUNCTION object_return_replace;
SELECT object_return_replace();

-- OBJECT-returning function creation stays gated without affecting ordinary scalar functions.
SET spark.sql.objectType.enabled=false;
CREATE TEMPORARY FUNCTION object_return_disabled()
  RETURNS OBJECT<a INT> RETURN object('a', 1);
CREATE TEMPORARY FUNCTION scalar_return_enabled(x INT)
  RETURNS INT RETURN x + 1;
SELECT scalar_return_enabled(1);
DROP TEMPORARY FUNCTION scalar_return_enabled;
SET spark.sql.objectType.enabled=true;

-- ASSERT ERROR: reordered, renamed, degree-mismatched, incompatible, nullable, and STRUCT/OBJECT
-- return assignments are rejected.
CREATE TEMPORARY FUNCTION object_return_reordered()
  RETURNS OBJECT<a INT, b STRING> RETURN object('b', 1, 'a', 'x');
CREATE TEMPORARY FUNCTION object_return_renamed()
  RETURNS OBJECT<a INT, b STRING> RETURN object('renamed', 1, 'b', 'x');
CREATE TEMPORARY FUNCTION object_return_degree()
  RETURNS OBJECT<a INT, b STRING> RETURN object('a', 1);
CREATE TEMPORARY FUNCTION object_return_incompatible()
  RETURNS OBJECT<a INT> RETURN object('a', array(1));
CREATE TEMPORARY FUNCTION object_return_nullable()
  RETURNS OBJECT<a INT NOT NULL> RETURN object('a', CAST(NULL AS INT));
CREATE TEMPORARY FUNCTION object_return_struct()
  RETURNS OBJECT<a INT> RETURN named_struct('a', 1);
CREATE TEMPORARY FUNCTION struct_return_object()
  RETURNS STRUCT<a: INT> RETURN object('a', 1);

-- Default expressions use the same OBJECT assignment rule.
CREATE TABLE testcat.object_default_exact (
  o OBJECT<a INT> DEFAULT object('A', 1)) USING parquet;
INSERT INTO testcat.object_default_exact VALUES (DEFAULT);
SELECT * FROM testcat.object_default_exact;
DROP TABLE testcat.object_default_exact;

CREATE TABLE testcat.object_default_widen (
  o OBJECT<a BIGINT> DEFAULT object('A', 1)) USING parquet;
INSERT INTO testcat.object_default_widen VALUES (DEFAULT);
SELECT * FROM testcat.object_default_widen;
DROP TABLE testcat.object_default_widen;

-- ASSERT ERROR: invalid OBJECT defaults are rejected.
CREATE TABLE testcat.object_default_reordered (
  o OBJECT<a INT, b STRING> DEFAULT object('b', 1, 'a', 'x')) USING parquet;
CREATE TABLE testcat.object_default_renamed (
  o OBJECT<a INT, b STRING> DEFAULT object('renamed', 1, 'b', 'x')) USING parquet;
CREATE TABLE testcat.object_default_degree (
  o OBJECT<a INT, b STRING> DEFAULT object('a', 1)) USING parquet;
CREATE TABLE testcat.object_default_incompatible (
  o OBJECT<a INT> DEFAULT object('a', array(1))) USING parquet;
CREATE TABLE testcat.object_default_nullable (
  o OBJECT<a INT NOT NULL> DEFAULT object('a', CAST(NULL AS INT))) USING parquet;
CREATE TABLE testcat.object_default_struct (
  o OBJECT<a INT> DEFAULT named_struct('a', 1)) USING parquet;
CREATE TABLE testcat.struct_default_object (
  s STRUCT<a: INT> DEFAULT object('a', 1)) USING parquet;

-- The resolver controls name matching for function returns and defaults.
SET spark.sql.caseSensitive=true;
CREATE TEMPORARY FUNCTION object_return_case_sensitive()
  RETURNS OBJECT<A INT> RETURN object('a', 1);
CREATE TABLE testcat.object_default_case_sensitive (
  o OBJECT<A INT> DEFAULT object('a', 1)) USING parquet;

SET spark.sql.caseSensitive=false;
