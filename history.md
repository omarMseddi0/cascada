> Historical evidence only. See [progress.md](progress.md) for the changes and follow-up qualifications.

# Cascada review and resumption notes · 12 December 2026

Start with the confirmed defects below. The first corrective test should be the two-day literal projection. Run it against Spark and the warmed engine and assert both the answer and the cache route. A passing comparison that only ran Spark twice proves nothing about reconstruction.

## Baseline

The original review covered commit `1f1c3f75799428a0aba1d197807d53ddfb15ec17` across all seven modules. Use `git diff --stat 1f1c3f7 HEAD` to inspect the subsequent implementation.

## Reproduced on a certified full cache hit

The extra probes use the existing app test ExactCubeDifferentialIntegrationTest, its default fixture seed 147811, 64 generated rows plus edge rows, INT amount, BIGINT ts, UTC, ANSI enabled, Spark 4.1.1, exact enabled, Valkey and fresh Delta data. Insert each projection below in this template and warm days 0 and 1 with the test's warm(factory, sql, 0, 2) helper. Compare entry.query(sql) with oracle.execute(physical(sql)). The oracle replaces the table path only. These use the ordinary bucket reconstruction shared with the exact-enabled fast path. Do not assign these defects to cross-shape planning.

```sql
SELECT <projection> FROM fact_data WHERE ts >= 0 AND ts < 172800
```

| ID | Projection | Spark | Warm result | Impact |
|---|---|---|---|---|
| A1 | `SUM(amount) AS s, 7 AS k` | s = -110, k = 7 | s = -110, k = 14 | High. A constant scales with the partial count. |
| A1b | `COUNT(*) AS n, 1+2 AS k` | n = 8, k = 3 | n = 8, k = 6 | Same cause for a constant expression. |
| A2 | `MAX(amount) AS v, MIN(amount) AS V` | v = 35, V = -49 | v = 35, V = -1 | High. Wrong extrema. Which operation wins can depend on iteration order. |
| A3 | `SUM(amount)/0 AS v` | DIVIDE_BY_ZERO, 22012 | null | High. The caller receives a successful response for an ANSI error. Also reproduced with `SUM(amount) AS v, SUM(amount)/SUM(amount) AS x` and `AND amount=0`. |
| A4 | `MAX(amount)+2147483647 AS v` | ARITHMETIC_OVERFLOW, 22003 | 2147483682 | High. Spark evaluates INT arithmetic here. |
| A5 | `SUM(amount)` | column sum(amount) | column SUM(amount) | Medium. Schema changes can break JSON field lookup even when values agree. |
| A6 | `SUM(CAST(amount AS DOUBLE)/3) AS v` | -36.666666666666664 | -36.66666666666667 | Precision observation. Reassociation can change the low bits. Spark itself may vary. Do not infer a consistent bias. |

### Root causes and acceptance tests

* **A1** — lib_sql CalciteCanonicalObjectFactory.java 213, 233–237 accepts integral literals recursively. SelectAggregateExtractor.java 28–34 skips projections with no aggregate. In lib_cache TypedFrameAggregator.java 28–40 every numeric non-key becomes a measure and AggregateFunctionResolver.java 66–79 assigns SUM by default. Represent invariant output expressions separately and evaluate them once per final row. Check empty scalar and grouped input, a group repeated on several days, one cached day plus a gap and full coverage.
* **A2** — SelectAggregateExtractor stores operations by original output label. FrameMergeService.java 158–159 and ColumnNames.java 17–18 collapse case, whitespace and backticks. TypedFrameAccumulator.java 100 resolves by this lossy key. Preserve output ordinal and expression identity through merge. Test reversed projection order, quoted labels with spaces, and exact duplicate names separately. A duplicate name is a different frame limitation.
* **A3–A4** — CompositeFrameExpression.java 40–59 uses LONG for integer literals and LONG arithmetic, and explicitly returns null for division by zero. SparkResultFrameMapper maps narrow integral values to LONG. An ANSI bit in the certificate isolates sessions but cannot implement ANSI arithmetic. Preserve analyzed expression types and evaluation semantics. Test ANSI on and off, null operands, overflow at intermediate expressions, division by a computed zero, and ordinary vs cached error codes.
* **A5** — Compare SqlTrees.outputName, CalciteCanonicalObjectFactory.outputColumns and FrameMergeService projection against Spark's analyzed output names. Preserve case and punctuation from the actual result schema. Include unaliased COUNT, MIN, MAX and arithmetic. Verify HTTP JSON keys, gRPC schema and Parquet names.
* **A6** — Decide the product's floating-point equality contract before changing comparison tests. Keep exact integer and decimal comparisons. Add cancellation-heavy sums and ordering near ties.

The first probe batch logged 26 cases. Sixteen compared equal, including two direct executions. Nine completed through cache with a comparison or Spark-error difference. Seven of these are A1 through A5 including both variants of A1 and A3. One is A6. The last only permuted two tied null sort keys, which SQL permits. One warm assertion saw zero newly warmed buckets when reusing an already warmed projection with different ORDER BY. Do not count it as a query failure. The scratch JUnit method catches individual differences to continue the census. Its Maven status alone is not the result.

## SQL compiler matrix

720 generated combinations exercised CalciteCanonicalObjectFactory, QueryHashGenerator and GapQueryBuilder in lib_sql. Six windows × ten projections × twelve predicates. Five equivalent windows used forward, reversed, BETWEEN and redundant bounds. The sixth added a literal below Long.MIN_VALUE. Predicates included escaped quotes, IN, LIKE, nulls, OR, NOT BETWEEN, fractional time, RAND and EXISTS. Projections included DISTINCT, window, FILTER, CASE, AVG and arithmetic. 350 reached gap rewriting for disjoint days 0 and 2, 50 carried a nonempty logic signature, 320 produced UnsupportedSqlException. All 350 had the intended inclusive range 0–259199 and yielded 70 hashes five times each. No unexpected exception. This checks compilation and identity only. It does not establish Spark equivalence or production route selection.

### Independent checks of the merge defects

* With exact composition **off**, all five selected warm queries read two ordinary buckets. A1 returned 14, A2 returned -1 for the minimum, A3 returned null, A4 returned 2147483682, and A5 uppercased the field. Switching the exact feature off does not isolate these issues.
* In a second Spark session with ANSI **off**, compared eleven projections with one warm day plus a Spark gap, then two warm days. Both layouts reproduced the same nine differences each. INT MAX plus 2147483647 produced 2147483682 instead of -2147483614. MAX times 100000000 produced 3500000000 instead of -794967296. A1, reversed A2, quoted aliases `a b` and `ab`, and unaliased SUM/MIN/MAX/COUNT(amount) also differed. MAX plus 1 and division by zero matched. This matters for the Gluten settings in SparkReference, whose default ANSI setting is false.

## Query failures and frame boundaries

### B1 · High · BETWEEN becomes invalid Spark SQL

```sql
SELECT COUNT(*) AS n FROM fact_data WHERE ts BETWEEN 0 AND 172799
```

The physical statement contains `ts BETWEEN ASYMMETRIC 0 AND 172799`. Spark rejects that syntax. Negative lower bounds can instead be parsed as subtraction from an unresolved column named ASYMMETRIC. All nine targeted variants failed, including NOT BETWEEN, numeric, time and string fields and predicates combined with a separate time window. Eleven other predicates matched, including inclusive comparisons, IN with NULL, null-safe equality, Unicode and LIKE ESCAPE. Spark's direct execution of each original statement succeeded.

Inspect lib_sql CalciteSql.java 38–45 and 181–197, LogicalToPhysicalSqlTranslator.java 79–118, and the SQL emitted by GapQueryBuilder. The matrix also recorded ASYMMETRIC inside retained gap predicates. Cover every emitter with Spark execution. Preserve inclusive and negated semantics through the AST, including nulls and parentheses. A string replacement across raw SQL would also affect literals and comments.

### B2 · High · Stack exhaustion on deep expressions

Tested five shapes at 10, 100, 500, 1000 and 2000 items with the JDK 21 default stack, twice. In each run 22 completed translation, canonicalization and exact recognition without an exception. A recognition decline counts as completion. Three produced StackOverflowError before Spark. This establishes a failed call, not a JVM outage. The sizes are observations and are JVM, JIT and stack dependent.

* Start with SELECT SUM(amount) AS v FROM fact_data WHERE ts>=0 AND ts<172800. Append 1000 successive +1 terms to SUM(amount) before AS. CalciteCanonicalObjectFactory.isMergeableMeasureExpression line 237 uses recursive stream traversal.
* At 2000 additions, or with 2000 equality comparisons joined by OR inside a parenthesized AND term, translation failed in LogicalToPhysicalSqlTranslator.java 144–153 and Calcite SqlShuttle.visit. The same-size flat IN list, CASE with many WHEN arms and wide projection completed.
* Test an iterative traversal and verify later visitors, gap rewriting and output rendering with the same shapes. Preserve arithmetic order, null semantics and floating-point grouping. No new query depth policy was introduced.

### B3 · Translation contract

Of 30 Spark-valid dialect probes, 21 matched as row multisets, one failed via B1 and eight raised UnsupportedSqlException during initial translation. Those eight used double-colon cast, DIV, star EXCEPT, GROUP BY ALL with count_if, LATERAL VIEW explode, DISTRIBUTE BY, SORT BY and LEFT ANTI JOIN. Translate runs before the uncacheable-query catch in ExecuteLogicalQueryService.java 58–73. A query can therefore be rejected even though direct Spark understands it. The README's direct-execution statement needs this qualification. Tests that passed included RLIKE, FILTER, grouping sets, ROLLUP, UNION ALL, scalar subqueries, a CTE, window RANGE, lambda transform, null-safe equality and multi-column COUNT DISTINCT. No ordered guarantee was tested by this batch.

### F1 · High · Parquet decimal precision

`SELECT CAST(0.1 AS DECIMAL(38,38)) AS v FROM fact_data WHERE ts=0 LIMIT 1` succeeded in Spark and reached export. Reading the exported file with Spark raised DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION, precision 39. In app QueryResponseEncoder.java 70–86 integerDigits starts at 1 and precision is integerDigits + scale. The frame loses the declared precision and scale. The same code infers (1,0) on an all-null decimal column. Preserve declared metadata through the schema and test round trips for scale 38, zero, negative, empty and all-null results through both transports.

### F2 · Medium · Valid results cannot enter the common frame

Using the F1 query template, raw Spark collected each of `array(amount, amount)`, `struct(region,device)`, `map('a',amount)`, `CAST(region AS BINARY)` and `amount AS v, region AS v`. The first four failed in SparkResultFrameMapper.java 136–170 with UnsupportedOperationException. The last failed in ResultFrameBuilder.java 53 with a duplicate column. This affects direct execution too. ApiFailure.java 16–39 maps these exceptions to INTERNAL_ERROR by inspection, with HTTP 500 or gRPC INTERNAL. The probes used the logical port, so those wire codes were inferred. Define representable schemas in the public contract and distinguish unsupported results from infrastructure failures. Also test timestamp, date and boolean metadata, which are represented as strings.

## Exact composition, storage and warming

* **Cross-shape checks passed.** Warm AVG(amount) by region and device for days 0–2. Compare nine filters × three measure lists × two windows × two consumers. Consumers use ordered top four with explicit null placement or a CTE plus row_number. Windows use [0,259200) and [1,345600). All 108 matched in row order, names and types. 96 were exact-cube and 12 used the existing route for the emoji predicate. These tests checked results, not every possible plan cost.
* **Built-in differential tests passed.** 256 adversarial SQL statements ran in each of cold, partial and full layouts with no failures. Two corpus runs reported 300 statements (175 reused and 125 declined) and another 125 reused. All 26 methods in ExactCubeDifferentialIntegrationTest passed, including Delta changes, provenance replacement, live-hour commits, cancellation, empty buckets and binary-distinct strings. Do not count each SQL invocation as a separate JUnit test.
* **V1 · Medium · Stale posting members.** In ValkeyExactCubeIndexIntegrationTest publish common and rare buckets with overlapping grain, then expire the common payload and its v2 manifest using the test server. The query correctly found one live candidate. Four shared sorted sets still contained both keys. ValkeyExactCubeStore.java 45–70 extends TTL on the entire posting, while 133–163 skips missing manifests. Continued publication can keep stale members alive and increase lookup cost. Verify with a rolling publication profile and concurrent republishing before changing lifecycle logic. No wrong result was observed.
* **V2 · Medium · Popularity double counting.** In an isolated database, leave a wrong-type value at one metadata key, record one observation, read hitCount, clear the bad metadata and read hitCount again. Observed 1 then 2. ValkeyQueryPopularityAdapter.java 70–100 issues independent ZINCRBY, HSET and EXPIRE operations and restores the whole observation batch on any failure. Successful increments can be applied again. This biases warming priorities. Test atomic accounting and the race between a metadata refresh and expired-rank pruning at lines 118–130. The latter is a source-level concern.
* **Performance observation.** The included 1.2 million-row, 12-bucket HTTP benchmark reported four-shape cache/Spark p50 of 138/151 ms and p95 of 214/179 ms. Six shapes gave 145/117 ms and 165/158 ms. Other work was running locally. These are diagnostic samples only. A cache hit did not consistently improve latency. Profile decode, merge, certificates and final encoding separately on representative infrastructure.

### P1 · Planner allocation growth

An isolated ExactCubePlanner.select measurement used one compatible fragment providing both SUM and COUNT per unit interval, one region key, one row and ten decoded and compressed bytes per fragment. Each plan selected every fragment. On the third invocation per size, JDK ThreadMXBean reported these planning-thread allocations, excluding candidate construction.

| Intervals | Allocated MiB | Elapsed ms |
|---:|---:|---:|
| 256 | 4.8 | 4.6 |
| 512 | 17.8 | 14.0 |
| 1024 | 70.6 | 78.7 |
| 2048 | 273.3 | 370.6 |

Allocation is cumulative, not peak resident memory. ExactCubePlanner.java 65–100 considers later scan endpoints for each reached cursor, even with complete cheap coverage. Allocation grew about fourfold per doubling in the larger samples. Investigate generating fewer provably dominated residual edges while preserving optimality. Use ExactCubePlannerTest's exhaustive oracle and check independent SUM/COUNT covers before and after. These synthetic timings are unsuitable as production thresholds.

## Code map for the next session

The Java review used spring-boot-hexagonal-company. This is a Java 21 project with explicit construction and ArchUnit boundaries. Keep Calcite and Spark analysis in their adapters. Express merge semantics through existing query and frame models. The normal query entry is ExecuteLogicalQueryService.query. The composition root is CascadaEngineFactory. The user requested review only.

| Module | Main / test Java files | Focus and evidence |
|---|---:|---|
| app | 43 / 29 | HTTP and gRPC enter the logical use case. Checked cancellation, error classification, JSON, Parquet, assembly and shutdown. QueryResponseEncoder needs F1. ApiFailure and the gRPC and HTTP mappings need F2 tests. |
| lib_sql | 37 / 19 | LogicalToPhysicalSqlTranslator and ScopedLogicalSqlTranslator run before canonicalization. CacheQueryFlattener, SqlCacheabilityGuard, time extraction, signatures, AVG expansion, disjoint gap rewriting and ExactCubeSqlAdapter are the main seams. LocalSparkConsistencyIntegrationTest.Harness uses an identity translator at line 154, explaining why a green BETWEEN case there can miss B1. |
| lib_cache | 186 / 54 | Safety rules, coverage, CacheExecutionEngine, FrameMergeService, TypedFrameAccumulator, exact eligibility, planner and state, warming generation, Valkey manifests, Arrow and portable codecs. Frame types are LONG, DOUBLE, STRING and DECIMAL. Distinguish group identity from aggregate identity. QueryHashGenerator omits order and limit so a shared hit must reapply postprocessing. |
| lib_spark | 10 / 6 | SparkDeltaQueryExecutor observes source identity, certifies intervals and creates temporary aggregate relations. DeltaBucketCertificates fingerprints matching file JSON, metadata and protocol. executeCollect materializes internal rows before the frame. Transport streaming does not remove that memory overlap. Test wide nullable strings and decimals separately from the 55M single-column case. |
| lib_identity | 1 / 2 | QueryHash validates 32 lowercase hex characters. Key semantics live mainly in QueryHashGenerator and CacheKeyFactory. Identity property and purity tests passed. No separate defect established here. |
| lib_spark_config | 11 / 4 | Checked executor memory split, CPU headroom, placement and Gluten defaults. Golden and invariant tests passed. ANSI mode changes the arithmetic oracle as demonstrated above. |
| lib_fabric | 22 / 5 | Checked ClusterSettingsService, scalar validation, template rendering and FabricClusterDeployer. Mock lifecycle and architecture tests passed. apply invokes createOrReplace sequentially. A later failed resource can leave earlier writes in place. Add a partial-apply mock test. No live cluster mutation was performed. |

The Maven boundary review covered Calcite 1.37.0, Spark 4.1.1 with Scala 2.13, Delta 4.1.0, Arrow 18.3.0, Zstd JNI 1.5.6-3, Lettuce 6.3.2.RELEASE, Parquet 1.16.0, Hadoop 3.4.2 and Fabric8 7.9.0. These are repository declarations. The review covers first-party library code and its dependency usage, not the internals of third-party projects. Native Gluten/Velox, a production Docker image, PowerShell bundle scripts, distributed storage and a live Kubernetes cluster remain unqualified. Do not infer distributed capacity or native semantics from local tests.

## How to continue

1. Turn the probes into failing assertions in the existing integration fixture, starting with A1–A4. Compare cold, partial, full and equivalent cross-shape results. Assert the route and the Spark error condition as well as the frame. For ties add a deterministic secondary sort key.
2. Cover B1 at the real logical port with a registered Delta source. For B2 isolate each visitor and compare deep and flat trees. Verify F1 with a Spark Parquet reader. For F2 settle the supported result contract before changing wire formats.
3. Address V1, V2 and P1 independently. Keep semantic equivalence checks for planner changes. Investigate whether old warmed payloads or manifests remain compatible before any deployment. No cache flush or key migration was performed.
4. Avoid repeated broad scans. Reuse the captured cases and the specific files above. Only repeat the complete reactor after changes affecting shared models, serialization, wiring or release qualification. Exercise native and cluster-specific paths in their own deployment environment.

## Execution ledger and evidence location

The original qualification used JDK 21, Maven 3.9.11 and isolated Valkey 8.1.3 test databases.

```sh
mvn -B test
# Before the next commands set CASCADA_TEST_VALKEY_URI to an empty disposable test database.
mvn -B -Plocal-spark -Dcascada.spark.integration=true -Dcascada.cache.spark.integration=true test
mvn -B -Plocal-spark -Dcascada.spark.integration=true -Dcascada.cache.spark.integration=true \
  -Dcascada.valkey.url="$CASCADA_TEST_VALKEY_URI" -Dcascada.large.result.integration=true \
  -Dtest=ValkeyFreshnessIntegrationTest,LargeResultIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false test
```

* Default build reported 798, with 635 executed and 163 skipped. The full Spark/Valkey profile then reported 874, with 870 executed and four skipped. Three Valkey freshness tests and the 55M-row test required separate activation. All four passed in a targeted follow-up. Zero build failures or test errors. The sets overlap, so the baseline and integration counts must not be added together.
* The full profile included 78 local consistency tests with 726 physical SQL executions and 22 Valkey/Spark process tests covering real transports and concurrent requests. The large test collected one LONG column with 55,000,000 rows in 8,890 ms and encoded JSON to a null stream in 1,445 ms. It did not exercise the network or a wide schema.
* The independent custom probes are separate from those totals. 105 of the 350 gap SQL strings in the compiler matrix contained ASYMMETRIC. The nine B1 executions establish the runtime issue independently.
