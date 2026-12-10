--SET spark.sql.objectType.enabled=true
--SET spark.sql.caseSensitive=false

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

-- ASSERT ERROR: ordering comparisons still reject OBJECT.
SELECT object('a', 1) < object('a', 2);
SELECT object('a', 1) <= object('a', 2);
SELECT object('a', 1) > object('a', 2);
SELECT object('a', 1) >= object('a', 2);
SELECT o FROM (SELECT object('a', 1) AS o) ORDER BY o;

-- ASSERT ERROR: explicit CAST between distinct OBJECT types stays rejected.
SELECT CAST(object('a', 1) AS OBJECT<a BIGINT>);
SELECT CAST(CAST(NULL AS OBJECT<a INT>) AS OBJECT<a BIGINT>);
