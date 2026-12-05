package com.cascada.sparkconfig.domain.ports.in;

import com.cascada.sparkconfig.domain.models.SparkExecutorPlan;
import com.cascada.sparkconfig.domain.models.SparkMemorySplit;
import com.cascada.sparkconfig.domain.models.SparkSizingRequest;

public interface DeriveSparkConfigurationUseCase {
    SparkMemorySplit deriveMemorySplit(int ramGigabytes, boolean glutenOffHeapEnabled);

    SparkExecutorPlan deriveExecutorPlan(SparkSizingRequest request);
}
