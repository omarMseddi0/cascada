# SQL equivalence at the cache boundary

## SQL-001 · P0 · Reproduced through the query use case

Run RollupProof.java on an empty disposable database. The Delta relation contains (country, ts, bytes) = (TN, 1, 3), (TN, 2, 4). The logical table traffic uses the physical column names.

```sql
SELECT country, SUM(z) AS v
FROM (SELECT country, ts, SUM(bytes) AS z
      FROM traffic WHERE ts >= 0 AND ts < 86400
      GROUP BY country, ROLLUP(ts)) q
GROUP BY country
```

The detail rows contribute 3 + 4. The subtotal contributes another 7. Direct Spark and the cold engine return 14. Manual warming [0,86399] reported one pattern, one written bucket and zero skips. The next answer was 7 with servedThroughCache=true. This uses ordinary storage with exact composition disabled. No cube manifest is needed.

CacheQueryFlattener.rewriteGroups lines 102–119 inserts every inner group expression in a set and tests only outer key membership. The country key passes even though ROLLUP duplicates contributions. Line 62 installs only the rewritten outer grouping. CalciteCanonicalObjectFactory lines 91 and 154 preserve this flattened SQL for bucket operations. BucketWarmer builds storage SQL from it. ExecuteCachedQueryService and CacheExecutionEngine retain originalPhysicalSql for authoritative execution. This explains why a cold test passes. The SQL probe with c/b mappings produced the same logic hash c43cc4f6a9b4bc9277245fb761a5a1c2 as a plain one-level SUM. The semantic error precedes hashing.

**Correction for approval.** Require a proof that the inner groups partition each input row exactly once before distributing SUM or summing COUNT. Check the complete inner grouping AST, including CUBE, empty grouping sets, repeated grouping sets and nested lists. Also check expression determinism, aggregation type and overflow semantics. Preserve the original nested query where no equivalence is established. Any change to execution routing needs explicit direction. Avoid global key deletion. Verify ordinary, mixed and certified paths with detail NULLs, empty sets, two days, and a warm plain SUM followed by the nested query. Assert exact result, schema and route. An AST check costs a traversal of the grouping expressions. Keeping the original aggregate can require another Spark shuffle.

## SQL-002 · P1 · Time lineage lost at an explicit CTE column list

Proof.java maps traffic.ts to ts and bytes to b with step 300. On the same two rows these forms have the same column bindings.

```sql
WITH q(t,x) AS (SELECT ts,bytes FROM traffic)
SELECT t,SUM(x) AS v FROM q GROUP BY t;

WITH q AS (SELECT ts AS t,bytes AS x FROM traffic)
SELECT t,SUM(x) AS v FROM q GROUP BY t;
```

ScopedLogicalSqlTranslator:54 stores Set.of() for the first form. Physical SQL groups raw t, yielding (1,3),(2,4). The second groups CAST(FLOOR(t / 300) * 300 AS BIGINT), yielding (0,7). This is a translation inconsistency under the configured grouped-time convention. No cache is involved. Preserve output lineage by projection position across explicit lists. Test positional renames, shadowed aliases, wildcard expansion, derived column lists and negative times. Do not infer time lineage from spelling alone. Verify intended behavior for users relying on raw timestamps before changing output.

## Other observed boundaries

SqlProbe.java exercised fourteen SQL forms. The three-stage projected CTE preserved physical c and b as the cube key and SUM input, with an outer statement for ordering. The simple canonicalizer rejected ORDER_BY around WITH. Exact recognition is separate from ordinary canonicalization. The correlated EXISTS rendered s.b = t.b and nested canonicalization declined it. A CTE joined to a registered table kept q.country and rewrote t.country to t.c. These translation checks alone do not prove join cardinality or reuse.

For integral seconds, ts > -1 AND ts <= 86399, reversed comparisons, and [0,86400) produced inclusive endpoints 0 and 86399. BETWEEN 86400 AND 172799 shared the logic hash while selecting another day. This is appropriate only when the range is separately represented by storage keys. Testing left open includes extreme BIGINT floor precision, alias shadowing under case-sensitive Spark, correlated aggregates, non-deterministic projections, escaped identifiers, time-zone changes, HAVING and window-frame equivalence across cache routes.
