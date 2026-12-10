package com.cascada.app.infra.configs;

import com.cascada.app.infra.configs.models.EngineSettings;
import com.cascada.app.infra.configs.models.ExactCubeSettings;
import com.cascada.cache.domain.models.config.CacheExecutionConfiguration;
import java.util.Objects;
import java.util.function.Function;

/** Reads the central engine/cache JSON with explicit, injected environment overrides. */
public final class EnvironmentSettingsReader {

    private final Function<String, String> environment;

    public EnvironmentSettingsReader(Function<String, String> environment) {
        this.environment = Objects.requireNonNull(environment, "environment");
    }

    /** Read every setting, falling back to the local defaults for anything unset. */
    public EngineSettings read() {
        return read(SettingValues.applicationConfiguration(environment));
    }

    EngineSettings read(com.fasterxml.jackson.databind.JsonNode configuration) {
        EngineSettings defaults = EngineSettings.localDefaults();
        var cache = SettingValues.section(configuration, "cache");
        var engine = SettingValues.section(configuration, "engine");
        var warming = SettingValues.section(configuration, "warming");
        CacheExecutionConfiguration cacheExecution = CacheExecutionConfiguration.builder()
                .bucketSeconds(longSetting("CASCADA_BUCKET_SECONDS",
                        SettingValues.jsonLong(cache, "bucketSeconds", defaults.cacheExecution().bucketSeconds())))
                .fixedStepSeconds(intSetting("CASCADA_FIXED_STEP_SECONDS",
                        SettingValues.jsonInt(cache, "fixedStepSeconds", defaults.cacheExecution().fixedStepSeconds())))
                .timeColumnName(setting("CASCADA_TIME_COLUMN",
                        SettingValues.jsonText(cache, "timeColumnName", defaults.cacheExecution().timeColumnName())))
                .mergeWorkerCount(positiveIntSetting("CASCADA_MERGE_WORKERS",
                        SettingValues.jsonInt(cache, "mergeWorkers", defaults.cacheExecution().mergeWorkerCount())))
                .build();

        String backend = setting("CASCADA_CACHE_BACKEND", SettingValues.jsonText(cache, "backend", "valkey"));
        if (!backend.trim().equalsIgnoreCase("valkey")) {
            throw new IllegalArgumentException("CASCADA_CACHE_BACKEND must be valkey: " + backend);
        }
        boolean localSpark = localSparkMode(setting("CASCADA_RUN_MODE", SettingValues.jsonText(engine, "runMode", "local")));

        return EngineSettings.builder()
                .cacheExecution(cacheExecution)
                .redisUri(setting("REDIS_URL", SettingValues.jsonText(cache, "redisUri", defaults.redisUri())))
                .mainTableName(setting("CASCADA_MAIN_TABLE_NAME",
                        SettingValues.jsonText(engine, "mainTableName", defaults.mainTableName())))
                .mainTablePath(setting("CASCADA_MAIN_TABLE_PATH",
                        SettingValues.jsonText(engine, "mainTablePath", defaults.mainTablePath())))
                .useLocalSpark(localSpark)
                .warmingTopNQueries(intSetting("CASCADA_WARMING_TOP_N",
                        SettingValues.jsonInt(warming, "topNQueries", defaults.warmingTopNQueries())))
                .build();
    }

    public static ExactCubeSettings readProcessExactCubeSettings() {
        return exactCubeSettings(System.getenv("CASCADA_EXACT_CUBE_ENABLED"),
                System.getenv().get("CASCADA_EXACT_CUBE_ACCESS_SCOPE"));
    }

    static ExactCubeSettings exactCubeSettings(String enabled, String accessScope) {
        return new ExactCubeSettings(Boolean.parseBoolean(enabled),
                accessScope == null ? "registered-source/full-table/v1" : accessScope);
    }

    private String setting(String name, String fallback) {
        String value = environment.apply(name);
        return value == null ? fallback : value;
    }

    private static boolean localSparkMode(String value) {
        return switch (value.trim().toLowerCase(java.util.Locale.ROOT)) {
            case "local" -> true;
            case "cluster" -> false;
            default -> throw new IllegalArgumentException("CASCADA_RUN_MODE must be local or cluster: " + value);
        };
    }

    private int intSetting(String name, int fallback) {
        return SettingValues.intValue(name, environment.apply(name), fallback, Integer.MIN_VALUE, Integer.MAX_VALUE);
    }

    private int positiveIntSetting(String name, int fallback) {
        return SettingValues.intValue(name, environment.apply(name), fallback, 1, Integer.MAX_VALUE);
    }

    private long longSetting(String name, long fallback) {
        return SettingValues.longValue(name, environment.apply(name), fallback, Long.MIN_VALUE, Long.MAX_VALUE);
    }
}
