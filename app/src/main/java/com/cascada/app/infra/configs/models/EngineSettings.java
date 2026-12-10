package com.cascada.app.infra.configs.models;

import com.cascada.cache.domain.models.config.CacheExecutionConfiguration;
import java.util.Objects;
import lombok.Builder;

/** Immutable deployment settings, for Spark execution and Valkey storage. */
@Builder
public record EngineSettings(CacheExecutionConfiguration cacheExecution,
                             String redisUri,
                             String mainTableName,
                             String mainTablePath,
                             boolean useLocalSpark,
                             int warmingTopNQueries) {

    public EngineSettings {
        Objects.requireNonNull(cacheExecution, "cacheExecution");
        Objects.requireNonNull(redisUri, "redisUri");
        Objects.requireNonNull(mainTableName, "mainTableName");
        Objects.requireNonNull(mainTablePath, "mainTablePath");
        if (warmingTopNQueries < 0) {
            throw new IllegalArgumentException("warmingTopNQueries must be >= 0, but was: " + warmingTopNQueries);
        }
    }

    /**
     * Settings suitable for a local developer run or a test: a {@code local[*]} Spark session, a
     * loopback Valkey, and the reference bucket/step configuration.
     */
    public static EngineSettings localDefaults() {
        return EngineSettings.builder()
                .cacheExecution(CacheExecutionConfiguration.defaults())
                .redisUri("redis://localhost:6379")
                .mainTableName("main_data_table")
                .mainTablePath("/tmp/cascada/main_data_table")
                .useLocalSpark(true)
                .warmingTopNQueries(50)
                .build();
    }
}
