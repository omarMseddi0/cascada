# Measurements at 9bb89ff

Local Ryzen 7 5700G, 30 GiB reported RAM, Microsoft JDK 21.0.13, Maven 3.9.9, Spark 4.1.1 local profile, Delta 4.1.0, loopback Valkey 8.1.3. Other test work overlapped on this host. Results are observations, not isolated capacity estimates.

ExactCubeDifferentialIntegrationTest:1234–1325 uses 1,200,000 Delta facts, twelve daily payloads and 257 final region keys. Each case warms the cache HTTP path once, alternates request order for five pairs, reads the complete HTTP body and compares parsed JSON with the Spark oracle. The test checks selected fragments, distinct grains, input rows, absence of residual SQL and zero tracked Spark calls on cache requests.

|Shapes|Compressed B|Decoded B|Cache p50 ms|Cache p95 ms|Spark p50 ms|Spark p95 ms|
|---|---:|---:|---:|---:|---:|---:|
|4|5,138,900|52,436,088|183.050|213.713|189.550|297.411|
|6|5,735,140|55,686,544|142.541|161.157|147.009|191.588|

Only the four-shape sample exceeded the historical 200 ms p95 target. Five samples cannot establish a service-level tail or a regression. Different grains and run order confound shape-count comparisons. These numbers include HTTP and decoding. No before/after measurement isolates the fused merge or gap overlap. Neither measured route had a Spark gap.

**PERF-001.** Each daily grain contains device=id or channel=3·id. Both are unique, so 100,000 rows survive daily aggregation. The fixture sets maximumCachedRows to 1,200,000. CacheSafetySettings defaults to 50,000. BucketWarmer:83 skips such a frame with that default after computing it. The measured twelve-payload route cannot be populated by that default warmer on this dataset. WarmingFreshnessTest.aFrameAboveTheRowCapIsComputedButNotStored exercises the policy. Retain the benchmark as configured-path evidence and add a default-settings run that asserts actual writes and route. No production policy change is proposed.

LargeResultIntegrationTest separately ran SELECT id FROM range(0,55000000,1,16) on local[4]. It checked row count and both endpoints. Collection and mapping took 8,921 ms and JSON to a null sink took 1,381 ms. One run, one long column, no network, no Delta read and no concurrent client load in that test. This is not an HTTP result or a high-cardinality reduction measurement.

No independent phase timings were collected for parsing, translation, hashing, safety, metadata, certification, index lookup, manifests, planning, retrieval, integrity, decompression, decoding, filtering, partitioning, reduction, alignment, division, selection, sorting or final frame creation. CPU, GC, allocation, retained heap, off-heap peaks, p99 and saturation throughput remain unmeasured. The matched Gluten and historical planner results in the repository are not current reruns.

## Three million predecoded input rows

MergeProbe reuses a one-million-row frame three times, filters device x, aggregates 500,000 surviving ids and requests the ten highest averages with deterministic tie ordering. Every repetition checks all output keys, means, sums and counts. One initial round per worker count is excluded. Ten measured rounds alternate order. Times below use the median per column and nearest-rank p95. The latter is the maximum for ten observations.

|Workers|Add p50 ms|Finish p50 ms|Total p50 ms|Total p95 ms|
|---|---:|---:|---:|---:|
|1|229.329|56.745|286.706|324.501|
|4|41.149|75.565|116.315|180.562|

In this run four workers reduced median total time by 59.4%, while median finalization took longer. The measured scope starts with state creation and ends with finish. It excludes frame generation, Valkey, Arrow, certification, Spark, HTTP and JVM launch. It compares worker counts on the same revision, not revisions. This single synthetic layout cannot establish a historical speedup. Raw samples follow in round, workers, add ns, finish ns, total ns order.

```csv
0,1,330414352,117526125,447940477
0,4,92568580,106122262,198690842
1,4,56724883,123836847,180561730
1,1,262337974,62163362,324501336
2,1,229082596,57344414,286427010
2,4,33438050,87750064,121188114
3,4,42980536,64049456,107029992
3,1,228252370,58733577,286985947
4,1,229574828,56145128,285719956
4,4,35182759,73929934,109112693
5,4,47376391,68736386,116112777
5,1,241659947,58310815,299970762
6,1,244534572,55184929,299719501
6,4,47573431,77824169,125397600
7,4,39316814,77199920,116516734
7,1,236952999,55693182,292646181
8,1,225112779,55681669,280794448
8,4,37817986,64916740,102734726
9,4,36332293,60528640,96860933
9,1,222415236,55916899,278332135
10,1,219746507,61093658,280840165
10,4,43255983,80600841,123856824
```
