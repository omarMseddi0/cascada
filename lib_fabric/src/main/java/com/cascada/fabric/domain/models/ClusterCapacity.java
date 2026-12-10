package com.cascada.fabric.domain.models;

import com.cascada.sparkconfig.domain.models.SparkMemorySplit;
import lombok.Builder;

@Builder
public record ClusterCapacity(SparkMemorySplit executorMemory, long executorHeapGigabytes, int executorCores,
                              int executorCoreLimit, long shufflePartitions, int minimumExecutors, int maximumExecutors,
                              int initialExecutors, int driverReplicas, boolean glutenEnabled, long driverMemoryGigabytes,
                              String driverMaxResultSize) { }
