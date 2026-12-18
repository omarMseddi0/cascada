# Spark, Delta and Fabric

SparkDeltaQueryExecutor uses SparkSession.builder and getOrCreate. SessionOwnershipCoordinator serializes local acquisition and marks whether a context existed. Supplied sessions are borrowed. LazyQueryExecutor holds a read lock during calls and a write lock on close. Multiple wrappers are not a reference counter. Test closing an owner while another borrower still has active work.

Source observation uses DeltaLog.update, protocol checks and current schema. executeBucket checks the optimized single Hadoop relation and PreparedDeltaFileIndex scanned snapshot before materializing the same dataset. No production versionAsOf, timestampAsOf or VERSION AS OF selection was found. Metadata observations are distinct from data selection. Ordinary SQL, gaps and outer statements use Spark SQL. Latest reads across multiple statements do not promise one common point in time. Spark 4.1.1 and Delta 4.1.0 internals such as classic Dataset and PreparedDeltaFileIndex are compatibility surfaces. Requalify scan inspection after dependency changes.

## FAB-001 and FAB-002 · Reproduced before deployment

Proof.java calls the real ClusterSettingsService with SparkConfigurationDeriver and renders the deployment. HTTP 9090 with default gRPC 9090 passes preparation at lines 49–50. ServerSettings then throws Invalid server ports or shutdown timeout. Validate the shared port contract before any apply. Include driver and block-manager socket conflicts in deployment tests. The renderer only generated text here. No live resources were applied.

At line 110 the expression heapGigabytes + offHeap + overhead wraps for CASCADA_EXECUTOR_MEMORY=9223372036854775807g. A 16 GiB executor accepts that heap with 9 GiB off-heap and 1 GiB overhead. Compare requested heap against remaining RAM by subtraction using widened arithmetic. Test the maximum representable number and ordinary exact-fit settings. Check driverPodMemory at ClusterManifestValues:49 for the analogous plus-one risk. Both checks can be done once during settings preparation without per-query cost.

## MEM-001 · Capacity mismatch risk

SparkReference defaults driver memory to 2g. ClusterSettingsService supplies driver max result 6g. ClusterManifestValues adds 1 GiB for pod memory. deployment.yaml uses that heap in JAVA_TOOL_OPTIONS and passes driver max result into Spark JSON. A serialized result policy cannot ensure enough heap for executeCollect plus the frame. Review actual operator settings and profile concurrent wide strings and native memory. No live pod OOM was reproduced. The local 55M test explicitly uses driver.maxResultSize=0 and a different JVM.

Fabric deploy applies resources sequentially via Fabric8 createOrReplace. Partial apply can leave earlier resources changed. Scale, restart and delete address the rendered cluster identity. ClusterManifestRenderer loads /fabric/deployment.yaml and performs text replacement. Legacy template files alone cannot change that code path. Verify JSON/YAML escaping for legitimate paths containing quotes before rollout. No live Kubernetes, HDFS, native Velox, remote object storage or distributed shuffle tests were run. Historical Gluten measurements belong to docs/gluten-performance.md and were not repeated.
