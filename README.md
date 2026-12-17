# Cascada

[SQL and cache review, reproductions and handoff](progress.md)

Cascada is a Java lakehouse query engine that uses a time-bucketed cache to reuse results of analytical queries. It accepts SQL, identifies reusable cached buckets, executes missing ranges against Spark and Delta Lake, and merges partial results into the requested output. After successful logical translation, queries that cannot safely use the cache can run directly on Spark. The logical parser accepts a subset of Spark SQL.

The cache stores columnar result frames and uses Valkey for production storage. Its merge pipeline combines aggregates across buckets, including reconstructing averages from sums and counts. Cache warming and query popularity tracking can prepare frequently used results in the background. The application exposes HTTP and gRPC APIs for queries, cache administration, and cluster lifecycle operations.

## How it fits together

| Module | Responsibility |
| --- | --- |
| `lib_identity` | Query identity value objects. |
| `lib_sql` | SQL parsing, canonicalization, cacheability checks, and rewriting missing ranges. |
| `lib_cache` | Bucket coverage, cache backends, result frames, merging, and warming. |
| `lib_spark` | Spark session and Spark/Delta query execution adapters. |
| `lib_spark_config` | Spark configuration derivation. |
| `lib_fabric` | Kubernetes cluster configuration and lifecycle operations. |
| `app` | Application wiring, configuration, HTTP and gRPC servers. |

Business capabilities keep their models, services, and ports under `domain`. Inbound adapters in `app` call inbound ports. The SQL and Spark/Delta libraries implement cache ports and keep their adapter code and configuration under `infra`. The process bootstrap assembles the capabilities and owns their lifetimes. Architecture tests verify this direction across the Maven modules.

## Build and test

Set `JAVA_HOME` to JDK 21 before running Maven. The reactor requires Java 21 to match the deployment runtime. From the repository root:

```sh
mvn test
mvn -Pdistribution -pl app -am package -DskipTests
```

The reactor targets Java 21, Spark 4.1.1, Scala 2.13, and Delta Lake 4.1.0. The distribution expects the deployment image to supply Spark and the compatible Gluten/Velox Delta bundle described in the [Dockerfile](Dockerfile). The `local-spark` Maven profile supplies Spark and Delta dependencies for local development.

## Exact cube composition

Set `CASCADA_EXACT_CUBE_ENABLED=true` to opt in. The exact route uses Valkey manifests scoped to a registered Delta table identity, schema, SQL semantics, and the configured `CASCADA_EXACT_CUBE_ACCESS_SCOPE`. The default scope assumes all query callers have the same table visibility.

All Delta data reads use native Spark latest reads, including warming, gap queries and outer SQL. Cascada never selects a historical commit. Independent statements can observe different appends while a query is running. File certificates describe current inputs for cache validation and do not select the data to read.

A forced manual warm replaces selected keys within the requested completed window. A scalar validation query covers all completed buckets in the lookback and checks the previous window before advancing its baseline. A detected scalar change invalidates history globally and rebuilds the selected patterns. Grouped validation can invalidate individual buckets across hashes. The validation SQL must reflect changes relevant to the cached aggregates. Without validation SQL, an uncertified key alone provides no evidence that the source is unchanged.

Exact composition reuses closed buckets only while their Delta interval certificates match. Certificates bind the table identity, schema, SQL semantics, access scope and the active Delta files that may contribute rows to the interval, including deletion vectors. Warming checks the planned Spark scan before publication. Writes to a different interval can leave a certificate valid when Delta can exclude the changed files. Residual and outer Spark SQL use ordinary latest reads. Composition checks used bucket certificates again before returning a result.

The same-query fast path and cross-shape plans share certified ordinary bucket payloads. Eligible single-input integral AVG, SUM and COUNT results publish manifests pointing to their actual physical measure columns. SUM-only warming also records the non-null count needed for the exactness check. COUNT alone cannot answer SUM or AVG. An older unverified bucket cannot satisfy a certified read.

Storage names are independent of request aliases for supported projections. For example, warming `SELECT region AS area, AVG(amount) AS mean` and requesting `SELECT region AS city, AVG(amount) AS price` over the same source, grain, filters and interval uses one bucket chain. ORDER BY and LIMIT apply after reconstruction. A changed source, filter, expression, grouping, access scope or certificate can invalidate reuse. The new projection identity isolates previously alias-bound ordinary keys. Allow for cold reads while the warmer repopulates the new keys.

Complete same-query hits take priority. For partial coverage the exact planner maximizes time covered for all required measures, then prefers same-query coverage and fewer payload reads. It preserves isolated cached buckets. Disjoint missing ranges that need the same measures share a single Spark statement with parenthesized time predicates. Spark runs alongside Valkey reads on the existing gap executor. Only the request thread feeds the accumulator, in plan order. Neither result sizes nor estimated Spark costs decide whether to scan covered time. The internal trace records selected fragments, residual SQL, the route and the reason. A `recovery:CubePopulationBoundException` indicates the non-null group count exceeded the existing proof of exact integral arithmetic.

During exact composition, worker partitions filter rows directly before updating their groups. Shared SUM and COUNT states keep the same typed row positions through finalization. Independent states align on checked, sorted group keys. Ordering and top-K selection use primitive row ids. The driver still materializes the selected aggregate frames and final output. Filtering reduces intermediate copies but still requires decoding the selected buckets.

Composition can supply a typed relation inside eligible CTEs, joins and subqueries. The resolver follows aliases through a chain of single-source projections and filters. It binds each column to the source visible in that scope. It does not flatten arbitrary catalog views, DISTINCT, computed projections or limited subqueries. Two registered names for the same eligible Delta data can share a bucket. A path configured only as HOT_VIEW stays outside raw bucket reuse. Filter narrowing requires the relevant key to survive in the stored grain. Stored values are compressed whole frames, so row filtering happens after decoding selected buckets.

For the qualification suite, use JDK 21 and an isolated disposable Valkey database:

```sh
export CASCADA_TEST_VALKEY_URI=redis://127.0.0.1:6379/15
mvn -Plocal-spark -Dcascada.spark.integration=true -Dcascada.cache.spark.integration=true test
```

The exact-cube tests emit route, residual, and HTTP last-byte measurements. The four- and six-shape benchmark warms ordinary buckets and checks their key identities and the result against ordinary Spark reads.

### Local native qualification

The [tested Gluten release](https://github.com/omarMseddi0/cascada/releases/tag/gluten-1.7.0-spark4.1-delta-linux-amd64) targets Linux x86-64 with Java 21 and local Delta files. Its SHA-256 is `37cf95718142fbce8f2d6d2e3a7346df6fbf3bf72465f0039344bee100bf4cd7`. Use the [local example](config/spark-gluten-local.example.json) as a test profile. Set both classpath entries to the installed JAR and put it first on the actual driver JVM classpath before Spark starts. Point `SPARK_CONFIG_PATH` at the edited copy and set `CASCADA_GLUTEN_ENABLED=true`. The native process test checks the executed plan for a Delta scan and native stages. Check individual statements too, since an enabled plugin does not guarantee native execution of every operator.

## Configuration and API

The server loads deployment settings from the JSON file specified by `CASCADA_CONFIG_PATH`, with supported environment variables overriding settings. These include `CASCADA_RUN_MODE`, `CASCADA_MAIN_TABLE_NAME`, `CASCADA_MAIN_TABLE_PATH`, `CASCADA_CACHE_BACKEND`, `CASCADA_HTTP_PORT`, and `CASCADA_GRPC_PORT`. Spark properties can also be supplied through `SPARK_CONFIG_PATH`; see the configuration readers in `app` and the [example Spark configuration](config/spark-gluten-local.example.json) for details. A suitable Delta table and Spark runtime are needed to execute queries.

HTTP provides `GET /health` and `POST /query`, as well as cache and cluster administration routes. For example, once a server and its data source are configured:

```sh
curl -X POST http://localhost:8000/query \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT COUNT(*) AS total FROM my_table","format":"json"}'
```

Query responses can be JSON or Parquet over HTTP. Use unique output labels and scalar columns representable as LONG, DOUBLE, STRING or DECIMAL. Nested values and binary columns are unsupported by the common result frame. The [gRPC contract](app/src/main/proto/query.proto) defines streaming query results and cache and cluster services. Exact supported cache shapes and deployment settings are determined by the implementation and tests; a successful direct query does not necessarily imply it was served from cache.
