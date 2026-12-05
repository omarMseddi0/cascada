package com.cascada.sparkconfig.infra.configs;

import com.cascada.sparkconfig.domain.models.SparkExecutorPlan;
import com.cascada.sparkconfig.domain.models.SparkMemorySplit;
import com.cascada.sparkconfig.domain.models.SparkReference;
import com.cascada.sparkconfig.infra.configs.models.SparkConfiguration;
import java.util.LinkedHashMap;
import java.util.Map;

/** Renders the executor plan as Spark, Delta, and Kubernetes configuration properties. */
public final class SparkPropertyMapper {
    private static final long ADVISORY_PARTITION_SIZE_BYTES = 267_108_864L;
    private static final int REFERENCE_SHUFFLE_PARTITIONS = 254;


    private SparkPropertyMapper() {
    }

    public static SparkConfiguration toSparkConfiguration(SparkExecutorPlan plan) {
        var placement = plan.placement();
        var memory = plan.memory();
        Map<String, String> entries = new LinkedHashMap<>();

        // --- Core executor / driver shape ---
        entries.put("spark.executor.memory", memory.heapAsSparkMemoryString());
        entries.put("spark.executor.cores", Integer.toString(plan.executorCores()));
        entries.put("spark.kubernetes.executor.limit.cores",
                Integer.toString(plan.executorCoreLimit()));
        entries.put("spark.executor.instances", Integer.toString(plan.initialExecutors()));
        entries.put("spark.driver.memory", SparkReference.DRIVER_MEMORY);
        addExecutorMemorySettings(entries, plan.glutenEnabled(), memory);

        // --- Delta extension / catalog / file sizing (always on; advisory size tracks the profile) ---
        entries.put("spark.sql.extensions", SparkReference.DELTA_EXTENSION);
        entries.put("spark.sql.catalog.spark_catalog", SparkReference.DELTA_CATALOG);
        entries.put("spark.sql.files.maxPartitionBytes", Long.toString(ADVISORY_PARTITION_SIZE_BYTES));
        entries.put("spark.databricks.delta.optimize.maxFileSize", Long.toString(ADVISORY_PARTITION_SIZE_BYTES));
        entries.put("spark.sql.adaptive.advisoryPartitionSizeInBytes", Long.toString(ADVISORY_PARTITION_SIZE_BYTES));

        // --- AQE always on (free wins, never a customer toggle) ---
        entries.put("spark.sql.adaptive.enabled", "true");
        entries.put("spark.sql.adaptive.skewJoin.enabled", "true");
        entries.put("spark.sql.adaptive.coalescePartitions.enabled", "true");
        entries.put("spark.sql.adaptive.localShuffleReader.enabled", "true");

        // --- Arrow always on ---
        entries.put("spark.sql.execution.arrow.pyspark.enabled", "true");

        // --- Parallelism (AQE re-coalesces at runtime, so the static baseline barely matters) ---
        entries.put("spark.default.parallelism", Integer.toString(REFERENCE_SHUFFLE_PARTITIONS));
        entries.put("spark.sql.shuffle.partitions", Integer.toString(REFERENCE_SHUFFLE_PARTITIONS));

        // --- Dynamic allocation from the placement budget ---
        entries.put("spark.dynamicAllocation.enabled", "true");
        // On Kubernetes there is no external shuffle service, so dynamic allocation is only legal
        // with shuffle tracking — without this key Spark refuses to start the application at all.
        entries.put("spark.dynamicAllocation.shuffleTracking.enabled", "true");
        entries.put("spark.dynamicAllocation.minExecutors", Integer.toString(placement.minimumExecutors()));
        entries.put("spark.dynamicAllocation.maxExecutors", Integer.toString(placement.maximumExecutors()));

        // --- Placement compiled to a Kubernetes node-selector hint ---
        entries.put("spark.kubernetes.node.selector." + placement.nodeSelectorLabel(),
                placement.nodeSelectorValue());

        return new SparkConfiguration(entries);
    }

    private static void addExecutorMemorySettings(Map<String, String> entries, boolean glutenEnabled,
                                                  SparkMemorySplit memorySplit) {
        if (glutenEnabled) {
            entries.put("spark.plugins", SparkReference.GLUTEN_PLUGIN);
            entries.put("spark.shuffle.manager", SparkReference.COLUMNAR_SHUFFLE_MANAGER);
        }
        if (memorySplit.offHeapGigabytes() > 0) {
            entries.put("spark.memory.offHeap.enabled", "true");
            entries.put("spark.memory.offHeap.size", memorySplit.offHeapGigabytes() + "g");
        }
        if (memorySplit.overheadGigabytes() > 0) {
            // The reserved overhead must reach Kubernetes explicitly: without this key Spark adds its
            // own default (10% of heap) ON TOP of heap + off-heap, and the pod exceeds the RAM knob —
            // the scheduler then rejects or OOMKills the executor.
            entries.put("spark.executor.memoryOverhead", memorySplit.overheadGigabytes() + "g");
        }
    }
}
