package com.cascada.cache.domain.models.safety;

import com.cascada.cache.domain.models.config.CacheExecutionConfiguration;
import com.cascada.cache.domain.models.time.CacheTimeConstants;
import java.util.Optional;
import java.util.Set;
import lombok.Builder;

/**
 * The inputs the safety rules read. Ported from the {@code config} / {@code cache_settings}
 * dictionaries threaded through {@code safety_rules.py}, but with one deliberate change of
 * <em>ownership</em> (plan §8.10): {@code highCardinalityColumns} and
 * {@code liquidClusteredFilterColumns} are no longer hand-maintained by the customer — they are
 * populated by the auto-profiler. The rule mechanism is unchanged; only who fills the sets moved.
 *
 * @param impossibleAggregates           aggregate substrings that cannot be bucketed (e.g. {@code DISTINCT},
 *                                        {@code MEDIAN}); presence forces a bypass
 * @param highCardinalityColumns          columns whose GROUP BY would materialise ~one row per value
 * @param liquidClusteredFilterColumns    columns where Delta data-skipping already makes the query fast
 * @param fixedStepSeconds                the universal internal storage step
 * @param cacheBucketHours                the bucket width in hours (default 24)
 * @param minimumCacheableTimeRangeSeconds optional floor on query duration; empty disables the check
 */
@Builder(toBuilder = true)
public record CacheConfiguration(Set<String> impossibleAggregates, Set<String> highCardinalityColumns,
                                 Set<String> liquidClusteredFilterColumns, int fixedStepSeconds,
                                 int cacheBucketHours, Optional<Long> minimumCacheableTimeRangeSeconds) {

    public CacheConfiguration {
        impossibleAggregates = Set.copyOf(impossibleAggregates);
        highCardinalityColumns = Set.copyOf(highCardinalityColumns);
        liquidClusteredFilterColumns = Set.copyOf(liquidClusteredFilterColumns);
        if (fixedStepSeconds <= 0) {
            throw new IllegalArgumentException("fixedStepSeconds must be > 0, but was: " + fixedStepSeconds);
        }
        if (cacheBucketHours <= 0) {
            throw new IllegalArgumentException("cacheBucketHours must be > 0, but was: " + cacheBucketHours);
        }
    }

    /** Aggregates that cannot be combined exactly across buckets or rolled up from a finer cube. */
    public static final Set<String> HOLISTIC_AGGREGATE_MARKERS = Set.of("DISTINCT", "MEDIAN", "PERCENTILE");

    /** A sensible default: the holistic-aggregate denylist, day buckets, the platform fixed step. */
    public static CacheConfiguration defaults() {
        return CacheConfiguration.builder()
                .impossibleAggregates(HOLISTIC_AGGREGATE_MARKERS)
                .highCardinalityColumns(Set.of())
                .liquidClusteredFilterColumns(Set.of())
                .fixedStepSeconds(CacheTimeConstants.DEFAULT_CACHE_STEP_SECONDS)
                .cacheBucketHours(24)
                .minimumCacheableTimeRangeSeconds(Optional.empty())
                .build();
    }

    /** Resolves safety rules for the cache's configured storage grain. */
    public static CacheConfiguration forExecution(CacheExecutionConfiguration execution,
                                                  Set<String> highCardinalityColumns,
                                                  Set<String> liquidClusteredFilterColumns,
                                                  Long minimumCacheableTimeRangeSeconds) {
        long bucketSeconds = execution.bucketSeconds();
        if (bucketSeconds % 3_600L != 0) {
            throw new IllegalArgumentException("CASCADA_BUCKET_SECONDS must be a whole number of hours");
        }
        return CacheConfiguration.builder()
                .impossibleAggregates(HOLISTIC_AGGREGATE_MARKERS)
                .highCardinalityColumns(highCardinalityColumns)
                .liquidClusteredFilterColumns(liquidClusteredFilterColumns)
                .fixedStepSeconds(execution.fixedStepSeconds())
                .cacheBucketHours(Math.toIntExact(bucketSeconds / 3_600L))
                .minimumCacheableTimeRangeSeconds(Optional.ofNullable(minimumCacheableTimeRangeSeconds))
                .build();
    }

    public CacheConfiguration withHighCardinalityColumns(Set<String> columns) {
        return toBuilder()
                .highCardinalityColumns(columns)
                .build();
    }

    public CacheConfiguration withLiquidClusteredFilterColumns(Set<String> columns) {
        return toBuilder()
                .liquidClusteredFilterColumns(columns)
                .build();
    }

    public CacheConfiguration withMinimumCacheableTimeRangeSeconds(long seconds) {
        return toBuilder()
                .minimumCacheableTimeRangeSeconds(Optional.of(seconds))
                .build();
    }
}
