# Coverage at 9bb89ff

Tracked inventory excluding this report. Production means all files under src/main including resources and proto. Lines include comments and blanks. Generated target trees and external dependencies are excluded. Test references are textual leads, not measured coverage.

|Module|Production|Test|Main + test lines|Responsibility|Primary reads of production|
|---|---:|---:|---:|---|---:|
|app|44|29|7709|Bootstrap and transports|22|
|lib_sql|39|19|7018|SQL compiler|1|
|lib_cache|192|55|22628|Cache, warming and merge|9|
|lib_spark|10|6|1467|Spark and Delta adapter|4|
|lib_spark_config|11|5|977|Resource derivation|2|
|lib_fabric|38|5|1953|Cluster management|10|
|lib_identity|1|2|90|Query identity|1|

Primary reads including tests and README — 56 files, 3,875 lines. Production subset — 49 files, 3,369 lines

Earlier interrupted work recorded 108 files, 9,831 lines under separate review. These are separated from primary reads because completeness cannot be verified. File lengths describe scope, not line-by-line coverage. Some reads used compacted source. Other targeted excerpts and automated scans receive no full-file credit. LEDGER.csv enumerates every outstanding path under early notes or inventory, including partial inspections. Full independent review remains incomplete.
