package com.cascada.sparkconfig.domain.models;

/** The derived executor budget and placement before rendering Spark properties. */
public record SparkExecutorPlan(SparkMemorySplit memory, int executorCores, int executorCoreLimit,
                                ExecutorPlacement placement, int initialExecutors, boolean glutenEnabled) { }
