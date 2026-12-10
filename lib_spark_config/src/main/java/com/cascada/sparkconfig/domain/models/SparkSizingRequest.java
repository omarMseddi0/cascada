package com.cascada.sparkconfig.domain.models;

import lombok.Builder;

/** Resources and placement selected for the Spark workload. */
@Builder
public record SparkSizingRequest(int ramGigabytes, int executorCores, ExecutorPlacement placement, WorkloadType workload) { }
