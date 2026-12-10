package com.cascada.sparkconfig.domain.models;

/** Resources and placement selected for the Spark workload. */
public record SparkSizingRequest(int ramGigabytes, int executorCores, ExecutorPlacement placement, WorkloadType workload) { }
