package com.cascada.sparkconfig.domain.models;

import lombok.Builder;

/** The derived executor budget and placement before rendering Spark properties. */
@Builder
public record SparkExecutorPlan(SparkMemorySplit memory, int executorCores, int executorCoreLimit,
                                ExecutorPlacement placement, int initialExecutors, boolean glutenEnabled) { }
