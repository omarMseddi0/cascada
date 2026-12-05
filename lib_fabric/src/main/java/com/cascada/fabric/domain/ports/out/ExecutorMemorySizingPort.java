package com.cascada.fabric.domain.ports.out;

import com.cascada.sparkconfig.domain.models.SparkMemorySplit;

@FunctionalInterface
public interface ExecutorMemorySizingPort {
    SparkMemorySplit deriveMemorySplit(int randomAccessMemoryGigabytes, boolean glutenOffHeapEnabled);
}
