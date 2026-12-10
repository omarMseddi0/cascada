package com.cascada.sparkconfig.domain.services;

import com.cascada.sparkconfig.domain.models.SparkExecutorPlan;
import com.cascada.sparkconfig.domain.models.SparkMemorySplit;
import com.cascada.sparkconfig.domain.models.SparkReference;
import com.cascada.sparkconfig.domain.models.SparkSizingRequest;
import com.cascada.sparkconfig.domain.ports.in.DeriveSparkConfigurationUseCase;
import java.util.Objects;

/** Derives executor resources and placement from the workload's inputs. */
public final class SparkConfigurationDeriver implements DeriveSparkConfigurationUseCase {
    /** Splits one executor's RAM between heap, Gluten off-heap, and overhead (invariant: sum <= RAM). */
    @Override
    public SparkMemorySplit deriveMemorySplit(int randomAccessMemoryGigabytes, boolean glutenOffHeapEnabled) {
        if (randomAccessMemoryGigabytes < SparkReference.MINIMUM_EXECUTOR_RAM_GIGABYTES) {
            throw new IllegalArgumentException("RAM must be at least 2 GiB to fit the minimum supported "
                    + "executor heap and explicit Spark overhead, but was: " + randomAccessMemoryGigabytes + " GiB");
        }
        int overhead = Math.max(1, randomAccessMemoryGigabytes / 10);
        if (!glutenOffHeapEnabled) {
            return SparkMemorySplit.builder()
                    .heapGigabytes(randomAccessMemoryGigabytes - overhead)
                    .offHeapGigabytes(0)
                    .overheadGigabytes(overhead)
                    .build();
        }
        // Reserve at least 1 GiB overhead, give the majority of the remainder to Velox off-heap.
        int remaining = randomAccessMemoryGigabytes - overhead;
        int offHeap = (int) (((long) remaining * 6) / 10);
        int heap = remaining - offHeap;
        return SparkMemorySplit.builder()
                .heapGigabytes(heap)
                .offHeapGigabytes(offHeap)
                .overheadGigabytes(overhead)
                .build();
    }

    @Override
    public SparkExecutorPlan deriveExecutorPlan(SparkSizingRequest request) {
        int cores = request.executorCores();
        if (cores <= 0 || cores == Integer.MAX_VALUE) {
            throw new IllegalArgumentException("core count must be between 1 and " + (Integer.MAX_VALUE - 1)
                    + ", but was: " + cores);
        }
        var placement = Objects.requireNonNull(request.placement(), "executorPlacement");
        var workload = Objects.requireNonNull(request.workload(), "workloadType");
        boolean glutenEnabled = workload.isGlutenOffHeapEnabled();
        var memory = deriveMemorySplit(request.ramGigabytes(), glutenEnabled);
        if (glutenEnabled && memory.offHeapGigabytes() == 0) {
            throw new IllegalArgumentException("Gluten requires at least "
                    + SparkReference.MINIMUM_GLUTEN_EXECUTOR_RAM_GIGABYTES + " GiB executor RAM");
        }
        int initialExecutors = SparkReference.initialExecutors(placement.minimumExecutors(), placement.maximumExecutors());
        return SparkExecutorPlan.builder()
                .memory(memory)
                .executorCores(cores)
                .executorCoreLimit(SparkReference.executorLimitCores(cores))
                .placement(placement)
                .initialExecutors(initialExecutors)
                .glutenEnabled(glutenEnabled)
                .build();
    }
}
