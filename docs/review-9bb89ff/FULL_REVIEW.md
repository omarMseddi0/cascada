# Cascada technical review · 18 December 2026

**Decision — hold deployment for workloads requiring Spark-equivalent cache results.** Evidence covers local execution and selected source paths. This is a partial audit. The reports below and the machine-readable ledger form the review.

## Baseline

The requested checkout started on perf/cube-merge-and-gaps at e991eb6, 35 commits ahead of stale local main, with untracked .idea/. Fetch showed main at 9bb89ff containing merge #10 and #9 (631597c). The tracked trees of e991eb6 and 9bb89ff were identical. Local main was occupied by another worktree with tracked changes and untracked development files. Its pull stopped before overwriting README. That worktree was detached at 4129be6 with its porcelain status preserved. The requested checkout was switched to main and fast-forwarded. No reset, new branch or local merge was used. Benchmarks used isolated tracked archives. No production source or execution policy changed.

## How a request becomes an answer

1. [Transport and assembly](ARCHITECTURE_REVIEW.md) bind query, cache and cluster ports. The API creates cancellation context, then executes the logical query. A returned frame is fully materialized before HTTP or gRPC output.
2. [SQL compilation](SQL_CORRECTNESS_REVIEW.md) maps registered tables and columns with Calcite, applies time grouping and separately attempts canonicalization. Translation errors can precede any execution. An unsupported canonical form can still be executable. SQL-002 occurs before source access. SQL-001 changes multiplicity between physical and storage SQL.
3. [Identity and coverage](CACHE_AND_CUBE_REVIEW.md) describes ordinary safety rules, local reuse, certified complete reads and cross-grain coverage. QueryHash validates the 32-character lowercase hexadecimal representation. Source and layout equivalence must be established upstream.
4. [Publication and freshness](WARMING_AND_FRESHNESS_REVIEW.md) explains demand, lookback boundaries, generation checks and source evidence. The same data can remain fresh and still be aggregated incorrectly.
5. [Reduction](MERGE_AND_PERFORMANCE_REVIEW.md) follows residual work and typed states into projection. NUM-001 demonstrates a route that avoids the cross-shape proof. NUM-002 explains the proof and its limits.
6. [Spark and Fabric](SPARK_AND_INFRASTRUCTURE_REVIEW.md) covers latest reads, memory ownership and deployment validation. [Measurements](PERFORMANCE_RESULTS.md) separate planner, in-memory reduction, HTTP and driver scope.

## Existing policy inventory

|Location|Observed behavior|
|---|---|
|CacheExecutionConfiguration, CacheTimeConstants|86,400 s bucket, 300 s step, default merge workers half available processors clamped to 1–4|
|TimeBucketCalculator|10,000 buckets per enumerated plan. Incomplete body moves to live tail|
|CubeShapeCatalog|256 windows, 64 shapes/window, 64 MiB retained-byte constant. This local catalog differs from exact manifest planning|
|InMemoryCoverageIndexAdapter|1 MiB family constant|
|CacheSafetySettings, BucketWarmer|50,000 default maximum stored rows. Grouping and filter guardrails and minimum range are operator inputs|
|ExactCubeState|2^22 non-null values per group on composed projection|
|ValkeyCacheBackendAdapter|MGET chunk 128, two in flight, 60 s command timeout constant|
|CascadaEngineFactory|Virtual gap threads, fixed merge and decode pools, linked queues, at most two decoded frames per visit with a 64 MiB estimate argument, 30 s task shutdown wait|
|ValkeyQueryPopularityAdapter, Utf8CachePolicy|10,000 pending constant, 16,384 UTF-8 entries and 1 MiB byte constant|
|QueryHttpServer, QueryGrpcService|HTTP listen backlog 64, gRPC payload target 64 KiB|
|ClusterSettingsService|One driver replica, positive ports through 65,535, 16 GiB executor, three cores and two to three executors by default|

These are observations, not recommendations. The list is not an exhaustive inventory of library defaults.

## Evidence and next work

[Tests and reproduction](TEST_COVERAGE_REVIEW.md) · [Findings](FINDINGS.csv) · [Code quality](CODE_QUALITY_REVIEW.md) · [Coverage](REVIEW_COVERAGE.md) · [File ledger](LEDGER.csv) · [Correction sequence](REMEDIATION_PLAN.md)

Earlier handoff claims are historical. Current runs verify selected routes, including 14 cached buckets and one residual on a twenty-day case (planning 1.848 ms), and a thirty-day case with 15 own days, five other and ten Spark days, then fifteen other days with no full-coverage Spark SQL. The tests do not establish global optimality across arbitrary independent spans, stale-source linearizability, production capacity or parity of all SQL shapes.
