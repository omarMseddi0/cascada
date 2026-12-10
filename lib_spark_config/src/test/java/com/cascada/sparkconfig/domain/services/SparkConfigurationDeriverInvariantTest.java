package com.cascada.sparkconfig.domain.services;

import com.cascada.sparkconfig.domain.models.ExecutorPlacement;
import com.cascada.sparkconfig.domain.models.SparkSizingRequest;
import com.cascada.sparkconfig.infra.configs.SparkPropertyMapper;
import com.cascada.sparkconfig.infra.configs.models.SparkConfiguration;
import com.cascada.sparkconfig.domain.models.SparkMemorySplit;
import com.cascada.sparkconfig.domain.models.WorkloadType;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The derivation invariants from TESTING §2.3 — checked across a wide knob matrix so a bad split or
 * a broken core relationship can never reach a customer cluster.
 */
class SparkConfigurationDeriverInvariantTest {

    private final SparkConfigurationDeriver deriver = new SparkConfigurationDeriver();

    @Property
    void memoryBudgetIsNeverOversubscribedRegardlessOfKnobsOrGluten(
            @ForAll @IntRange(min = 2, max = 256) int randomAccessMemoryGigabytes,
            @ForAll boolean glutenOffHeapEnabled) {
        SparkMemorySplit split = deriver.deriveMemorySplit(randomAccessMemoryGigabytes, glutenOffHeapEnabled);
        assertThat(split.totalGigabytes()).isLessThanOrEqualTo(randomAccessMemoryGigabytes);
        assertThat(split.heapGigabytes()).isPositive();
    }

    @Test
    void smallestSupportedMemoryBudgetIncludesExplicitSparkOverhead() {
        for (boolean glutenOffHeapEnabled : new boolean[]{false, true}) {
            SparkMemorySplit split = deriver.deriveMemorySplit(2, glutenOffHeapEnabled);
            assertThat(split.heapGigabytes()).isEqualTo(1);
            assertThat(split.overheadGigabytes()).isEqualTo(1);
            assertThat(split.totalGigabytes()).isEqualTo(2);
        }
    }

    @Test
    void largeGlutenMemoryBudgetDoesNotOverflowIntermediateArithmetic() {
        SparkMemorySplit split = deriver.deriveMemorySplit(Integer.MAX_VALUE, true);

        assertThat(split.heapGigabytes()).isPositive();
        assertThat(split.offHeapGigabytes()).isPositive();
        assertThat(split.totalGigabytes()).isEqualTo(Integer.MAX_VALUE);
    }

    @Property
    void limitCoresIsAlwaysExactlyOneAboveExecutorCores(
            @ForAll @IntRange(min = 1, max = 64) int processorCoreCount) {
        var request = SparkSizingRequest.builder()
                .ramGigabytes(16)
                .executorCores(processorCoreCount)
                .placement(ExecutorPlacement.SPREAD_ACROSS_NODES)
                .workload(WorkloadType.MIXED)
                .build();
        SparkConfiguration configuration = SparkPropertyMapper.toSparkConfiguration(deriver.deriveExecutorPlan(request));
        int cores = Integer.parseInt(configuration.require("spark.executor.cores"));
        int limitCores = Integer.parseInt(configuration.require("spark.kubernetes.executor.limit.cores"));
        assertThat(limitCores).isEqualTo(cores + 1);
    }

    @Property
    void parallelismKeysAlwaysAgree(
            @ForAll @IntRange(min = 4, max = 256) int randomAccessMemoryGigabytes,
            @ForAll @IntRange(min = 1, max = 64) int processorCoreCount) {
        var request = SparkSizingRequest.builder()
                .ramGigabytes(randomAccessMemoryGigabytes)
                .executorCores(processorCoreCount)
                .placement(ExecutorPlacement.DEDICATED_NODE_POOL)
                .workload(WorkloadType.MIXED)
                .build();
        SparkConfiguration configuration = SparkPropertyMapper.toSparkConfiguration(deriver.deriveExecutorPlan(request));
        assertThat(configuration.require("spark.default.parallelism"))
                .isEqualTo(configuration.require("spark.sql.shuffle.partitions"));
    }

    @Property
    void dynamicAllocationBoundsAreOrderedAndComeFromThePlacement(
            @ForAll ExecutorPlacement placement) {
        var request = SparkSizingRequest.builder()
                .ramGigabytes(16)
                .executorCores(8)
                .placement(placement)
                .workload(WorkloadType.MIXED)
                .build();
        SparkConfiguration configuration = SparkPropertyMapper.toSparkConfiguration(deriver.deriveExecutorPlan(request));
        int minimum = Integer.parseInt(configuration.require("spark.dynamicAllocation.minExecutors"));
        int maximum = Integer.parseInt(configuration.require("spark.dynamicAllocation.maxExecutors"));
        assertThat(minimum).isEqualTo(placement.minimumExecutors());
        assertThat(maximum).isEqualTo(placement.maximumExecutors());
        assertThat(minimum).isLessThanOrEqualTo(maximum);
        int initial = Integer.parseInt(configuration.require("spark.executor.instances"));
        assertThat(initial).isBetween(minimum, maximum);
    }

    @Test
    void adaptiveQueryExecutionAndArrowAreAlwaysOn() {
        var request = SparkSizingRequest.builder()
                .ramGigabytes(32)
                .executorCores(8)
                .placement(ExecutorPlacement.SPOT_OK)
                .workload(WorkloadType.INTERACTIVE_DASHBOARD)
                .build();
        SparkConfiguration configuration = SparkPropertyMapper.toSparkConfiguration(deriver.deriveExecutorPlan(request));
        assertThat(configuration.require("spark.sql.adaptive.enabled")).isEqualTo("true");
        assertThat(configuration.require("spark.sql.adaptive.skewJoin.enabled")).isEqualTo("true");
        assertThat(configuration.require("spark.sql.adaptive.coalescePartitions.enabled")).isEqualTo("true");
        assertThat(configuration.require("spark.sql.adaptive.localShuffleReader.enabled")).isEqualTo("true");
        assertThat(configuration.require("spark.sql.execution.arrow.pyspark.enabled")).isEqualTo("true");
    }

    @Test
    void glutenWorkloadSizesOffHeapWithoutOversubscribing() {
        var request = SparkSizingRequest.builder()
                .ramGigabytes(32)
                .executorCores(8)
                .placement(ExecutorPlacement.DEDICATED_NODE_POOL)
                .workload(WorkloadType.BATCH_TRANSFORM)
                .build();
        SparkConfiguration configuration = SparkPropertyMapper.toSparkConfiguration(deriver.deriveExecutorPlan(request));
        assertThat(configuration.containsKey("spark.memory.offHeap.size")).isTrue();
        SparkMemorySplit split = deriver.deriveMemorySplit(32, true);
        assertThat(split.offHeapGigabytes()).isPositive();
        assertThat(split.totalGigabytes()).isLessThanOrEqualTo(32);
    }

    @Test
    void nonGlutenWorkloadReservesExplicitContainerOverhead() {
        var request = SparkSizingRequest.builder()
                .ramGigabytes(8)
                .executorCores(4)
                .placement(ExecutorPlacement.DEDICATED_NODE_POOL)
                .workload(WorkloadType.MIXED)
                .build();
        SparkConfiguration configuration = SparkPropertyMapper.toSparkConfiguration(deriver.deriveExecutorPlan(request));
        assertThat(configuration.require("spark.executor.memory")).isEqualTo("7g");
        assertThat(configuration.require("spark.executor.memoryOverhead")).isEqualTo("1g");
    }

    @Test
    void rejectsNonPositiveCoreCountAndRamBelowMinimumSupportedSplit() {
        assertThatThrownBy(() -> SparkPropertyMapper.toSparkConfiguration(deriver.deriveExecutorPlan(
                SparkSizingRequest.builder()
                .ramGigabytes(16)
                .executorCores(0)
                .placement(ExecutorPlacement.SPREAD_ACROSS_NODES)
                .workload(WorkloadType.MIXED)
                .build())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> deriver.deriveMemorySplit(0, false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> deriver.deriveMemorySplit(1, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("2 GiB");
        assertThatThrownBy(() -> deriver.deriveMemorySplit(1, true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Spark overhead");
        assertThatThrownBy(() -> SparkPropertyMapper.toSparkConfiguration(deriver.deriveExecutorPlan(
                SparkSizingRequest.builder()
                .ramGigabytes(1)
                .executorCores(4)
                .placement(ExecutorPlacement.DEDICATED_NODE_POOL)
                .workload(WorkloadType.MIXED)
                .build())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SparkPropertyMapper.toSparkConfiguration(deriver.deriveExecutorPlan(
                SparkSizingRequest.builder()
                .ramGigabytes(16)
                .executorCores(Integer.MAX_VALUE)
                .placement(ExecutorPlacement.DEDICATED_NODE_POOL)
                .workload(WorkloadType.MIXED)
                .build())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("core count");
    }

    @Test
    void configurationEntriesAreDefensivelyCopiedAndReadOnly() {
        java.util.Map<String, String> source = new java.util.HashMap<>();
        source.put("spark.executor.memory", "8g");
        SparkConfiguration configuration = new SparkConfiguration(source);

        source.put("spark.executor.memory", "16g");
        assertThat(configuration.require("spark.executor.memory")).isEqualTo("8g");
        assertThatThrownBy(() -> configuration.entries().put("spark.executor.cores", "2"))
                .isInstanceOf(UnsupportedOperationException.class);
    }
}
