package com.cascada.spark.infra.models.spark;

import com.cascada.cache.domain.models.frame.ColumnType;

public record SparkColumnPlan(ColumnType type, byte getter) { }
