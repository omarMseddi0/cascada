# Cascada

Cascada is a Java lakehouse query engine that uses a time-bucketed cache to reuse results of analytical queries. It accepts SQL, identifies reusable cached buckets, executes missing ranges against Spark and Delta Lake, and merges partial results into the requested output. Queries that cannot safely use the cache take the direct execution path.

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

Exact composition reuses closed buckets only while their Delta interval certificates match. Certificates bind the table identity, schema, SQL semantics, access scope and the active Delta files that may contribute rows to the interval, including deletion vectors. Warming checks the planned Spark scan before publication. Writes to a different interval can leave a certificate valid when Delta can exclude the changed files. Residual and outer Spark SQL use ordinary latest reads. Composition checks used bucket certificates again before returning a result.

The same-query fast path and cross-shape plans share the certified ordinary bucket payload. Earlier unverified keys cannot satisfy a certified read. Eligible integral AVG buckets publish a manifest without storing a second aggregate payload. Other supported ordinary bucket shapes can use the certified same-query path. The validation canary is optional and covers the changes its configured SQL can detect.

Composition can supply a typed relation inside eligible CTEs, joins and subqueries. Filter narrowing requires the relevant key to survive in the stored grain. Stored values are compressed whole frames, so row filtering happens after decoding selected buckets.

For the qualification suite, use JDK 21 and an isolated disposable Valkey database:

```sh
export CASCADA_TEST_VALKEY_URI=redis://127.0.0.1:6379/15
mvn -Plocal-spark -Dcascada.spark.integration=true -Dcascada.cache.spark.integration=true test
```

The exact-cube tests emit route, residual, and HTTP last-byte measurements. The four- and six-shape benchmark warms ordinary buckets and checks their key identities and the result against ordinary Spark reads.

## Configuration and API

The server loads deployment settings from the JSON file specified by `CASCADA_CONFIG_PATH`, with supported environment variables overriding settings. These include `CASCADA_RUN_MODE`, `CASCADA_MAIN_TABLE_NAME`, `CASCADA_MAIN_TABLE_PATH`, `CASCADA_CACHE_BACKEND`, `CASCADA_HTTP_PORT`, and `CASCADA_GRPC_PORT`. Spark properties can also be supplied through `SPARK_CONFIG_PATH`; see the configuration readers in `app` and the [example Spark configuration](config/spark-gluten-local.json) for details. A suitable Delta table and Spark runtime are needed to execute queries.

HTTP provides `GET /health` and `POST /query`, as well as cache and cluster administration routes. For example, once a server and its data source are configured:

```sh
curl -X POST http://localhost:8000/query \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT COUNT(*) AS total FROM my_table","format":"json"}'
```

Query responses can be JSON or Parquet over HTTP. The [gRPC contract](app/src/main/proto/query.proto) defines streaming query results and cache and cluster services. Exact supported cache shapes and deployment settings are determined by the implementation and tests; a successful direct query does not necessarily imply it was served from cache.
