# Qualification and reproduction

Run in a fresh tracked checkout with JDK 21, Maven 3.9.9, local Spark dependencies and **dedicated empty disposable Valkey only**. The upstream suite exercises destructive cache operations. Supply CASCADA_TEST_VALKEY_URI from the isolated fixture. Never use an existing application database. The first run used a server on loopback port 49587, DB 15. The supplemental run used a separate archive and server on port 49590, DB 15.

```sh
mvn -fae -Plocal-spark -Dcascada.spark.integration=true -Dcascada.cache.spark.integration=true test
# In a separate copy with its own empty disposable database
mvn -Plocal-spark -Dtest=ValkeyFreshnessIntegrationTest,LargeResultIntegrationTest \
  -Dsurefire.failIfNoSpecifiedTests=false -Dcascada.valkey.url="$CASCADA_TEST_VALKEY_URI" \
  -Dcascada.large.result.integration=true test
```

The first run skips four ValkeyFreshnessIntegrationTest cases because that class reads a system property. LargeResultIntegrationTest is also opt-in. All five passed separately. Treat Spark error-parity log messages separately from Surefire failures.

## Standalone probes

After the first build, in its checkout, recover the actual test classpath and compile the six supplied source files outside the reactor. Set D to the review directory. Each Delta proof needs a separate fresh Valkey instance. Each creates a temporary Delta table. Use a disposable working directory. The two regression programs intentionally exit with failed parity assertions on the reviewed revision.

```sh
D="$PWD/docs/review-9bb89ff"
CP=$(python3 -c 'import glob,xml.etree.ElementTree as E; print(E.parse(glob.glob("app/target/surefire-reports/TEST-*.xml")[0]).find(".//property[@name=\"java.class.path\"]").get("value"))')
OUT=$(mktemp -d)
javac -proc:none -cp "$CP" -d "$OUT" "$D"/*.java
cd "$OUT"
run_probe() {
  java -Dio.netty.tryReflectionSetAccessible=true --add-opens=java.base/jdk.internal.misc=ALL-UNNAMED \
    --add-opens=java.base/java.nio=ALL-UNNAMED -cp "$OUT:$CP" "$1"
}
run_probe SqlProbe
run_probe com.cascada.cache.domain.services.cube.Proof
run_probe com.cascada.cache.domain.services.cube.MergeProbe
run_probe com.cascada.cache.domain.services.cube.PlannerProbe
# Set CASCADA_TEST_VALKEY_URI to a fresh disposable Valkey before each command below.
run_probe com.cascada.app.bootstrap.RollupProof
run_probe com.cascada.app.bootstrap.AverageProof
```

The SQL and configuration probes print observations. The two end-to-end assertions use exact equality with Spark. Cache rounding may alter sorting and later predicates even when a display rounds both numbers similarly. No floating tolerance was applied. The fixture programs assert the divergent cell, not full schema parity.

## Matrix and limits

|Scope|Evidence|What remains|
|---|---|---|
|Aligned days|PlannerProbe passed 216 combinations. Width normalized to 1, windows 1, 2, 7, 30, 90, 365, 730, 1460, 2048. Seed 147811. Coverage floor(days × percentage / 100) for 0, 10, 25, 50, 75, 90, 99, 100. SUM, COUNT and both. Duplicate and wider candidates, shuffle, per-measure cursor and occupancy oracle.|Synthetic descriptors. No certificate or SQL cost. Small windows collapse percentages.|
|Edges and islands|HEAD_TAIL_REUSE seven cases, four cached. Twenty-day and thirty-day route traces. ExactCubePlannerTest checks isolated and overlapping intervals.|Every layout crossed with partial endpoints, concurrency and invalidation.|
|SQL|ExactCubeDifferentialIntegrationTest passed 38 tests. Seed 147811 adversarial suite logged 256 cold, partial and full comparisons per mode. Corpus logs showed 125/125 reused and another 175 reused, 125 declined out of 300.|The two new failing SQL use-case assertions and explicit time-list divergence were missed.|
|Typed aggregation|ExactCubeStateTest checks separate state alignment, unequal keys, out-of-top-K invalid groups and filtered reduction. MergeProbe checks 500,000 keys. Local consistency tests include negatives, empty scalars and unicode ordering.|Extreme skew, decimal overflow across all modes, duplicate-row multisets for all unordered cases, source appends interleaved at every phase.|
|Transport and storage|Process integration exercises both transports, hot hits, forced warming, corruption repair and reconnect. Freshness suite uses real Valkey.|Live partitions, distributed failover, native offload, cloud storage and slow-client timing.|

Additional cases should compare ordered column names and types, null masks, exact numeric values, row count and multiplicity, SQL errors, route, selected keys and physical interval union. Use a frequency map of typed tuples for unordered results. For ORDER BY with ties, compare peer multisets unless the query supplies a total order.

## Surefire reconciliation

The first reactor completed successfully in 9 min 36 s. Maven totals by module were identity 3, cache 418, Spark configuration 16, Fabric 31, SQL 203, Spark 27 and app 212. Total 910, passed 905, skipped 5, failed 0. All five skipped cases passed in the separate run, yielding 910 executed and passed, zero remaining skips. XML alone totals 904 because two classes each produced two console summaries under different engines. TimeBucketCalculatorTest ran 2 + 12 and SparkConfigurationDeriverInvariantTest ran 4 + 7. The class XML retained only the latter counts. Source annotations confirm 14 and 11 cases respectively.

Separately, both new parity assertions failed. The planner's 216 combinations and the benchmark repetitions are internal checks, excluded from reactor counts.
