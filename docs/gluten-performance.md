# Local Spark and Gluten measurements · December 13, 2026

| Workload | Vanilla Spark | Gluten | Speedup | Time saved |
|---|---:|---:|---:|---:|
| TPC-H SF1 · 22 queries | 25.14 s | 15.02 s | 1.67× | 40.2% |
| 100M events · 8 queries | 19.77 s | 9.80 s | 2.02× | 50.5% |

The totals are medians of three complete passes per engine after one excluded warm-up pass. Speedup is Spark elapsed time divided by Gluten elapsed time. Each table below reports the per-query median. An entire pass can have a different median from the sum of individual medians.

## Setup

Linux x86-64, Java 21, Spark 4.1.1, Delta 4.1.0, [Gluten 1.7.0 release](https://github.com/omarMseddi0/cascada/releases/tag/gluten-1.7.0-spark4.1-delta-linux-amd64) with Velox. Local six-core sessions, 3 GiB JVM heap, 6 GiB off-heap, six shuffle partitions, UTC and ANSI disabled on both. Gluten used the release JAR first on both classpaths, native shuffle, Delta and Gluten extensions, memory isolation, automatic spill strategy and dynamic off-heap sizing disabled.

A timed interval includes Cascada SQL translation, Spark planning, execution and collecting rows. It excludes startup, fixture generation, result hashing, Valkey and HTTP. Each engine had a separate JVM reading the same Delta files. Spark ran first on TPC-H and Gluten ran first on the events workload. OS page cache was left intact. The SQL translator build preceded the final composite ingredient-name change, which applies to cached frames. No cache hit was timed.

Rows match means the sorted multiset of SHA-256 row digests, including duplicates, agreed across both engines in all four passes. Native stages is the minimum number of WholeStageTransformer nodes observed across the measured passes. This does not prove every operator was native. Velox emitted type-calculation diagnostics about precision during TPC-H. Those queries completed and their row digests matched. These are local engineering measurements. The synthetic table occupied 1.87 GB on disk. The earlier 10 GB dataset was different. No official TPC score is claimed.

## TPC-H

| Query | Spark ms | Gluten ms | Speedup | Native stages | Rows match |
|---|---:|---:|---:|---:|---|
| Q1 | 2,587.8 | 329.3 | 7.86× | 3 | True |
| Q2 | 983.3 | 836.7 | 1.18× | 9 | True |
| Q3 | 797.2 | 609.5 | 1.31× | 4 | True |
| Q4 | 710.7 | 435.1 | 1.63× | 5 | True |
| Q5 | 1,370.2 | 972.9 | 1.41× | 9 | True |
| Q6 | 272.5 | 228.5 | 1.19× | 2 | True |
| Q7 | 1,240.5 | 895.0 | 1.39× | 8 | True |
| Q8 | 1,203.5 | 1,107.9 | 1.09× | 10 | True |
| Q9 | 1,741.0 | 1,008.5 | 1.73× | 9 | True |
| Q10 | 1,223.0 | 880.5 | 1.39× | 6 | True |
| Q11 | 786.1 | 649.2 | 1.21× | 7 | True |
| Q12 | 787.2 | 460.0 | 1.71× | 5 | True |
| Q13 | 926.7 | 432.4 | 2.14× | 5 | True |
| Q14 | 492.1 | 433.9 | 1.13× | 3 | True |
| Q15 | 824.2 | 547.9 | 1.50× | 6 | True |
| Q16 | 849.7 | 565.6 | 1.50× | 6 | True |
| Q17 | 1,438.1 | 659.7 | 2.18× | 5 | True |
| Q18 | 2,147.7 | 953.8 | 2.25× | 5 | True |
| Q19 | 811.7 | 456.9 | 1.78× | 3 | True |
| Q20 | 843.3 | 733.4 | 1.15× | 8 | True |
| Q21 | 2,168.9 | 1,366.8 | 1.59× | 8 | True |
| Q22 | 905.3 | 619.3 | 1.46× | 6 | True |

## Synthetic 100-million-row Delta events

| Query | Spark ms | Gluten ms | Speedup | Native stages | Rows match |
|---|---:|---:|---:|---:|---|
| Regional SUM and COUNT | 882.6 | 449.1 | 1.97× | 2 | True |
| Filtered AVG | 773.9 | 531.4 | 1.46× | 2 | True |
| Hourly regional rollup | 2,589.1 | 1,450.3 | 1.78× | 2 | True |
| Conditional revenue | 1,324.0 | 867.4 | 1.53× | 2 | True |
| Top 100 customers | 8,177.1 | 3,179.5 | 2.57× | 2 | True |
| Distinct customers | 2,877.1 | 1,493.8 | 1.93× | 3 | True |
| Ranked CTE | 1,106.0 | 530.0 | 2.09× | 3 | True |
| Multi-aggregate | 1,857.3 | 1,265.7 | 1.47× | 2 | True |
