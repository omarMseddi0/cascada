package com.cascada.cache.domain.models.config;

import java.time.Duration;
import java.util.Objects;
import lombok.Builder;

/**
 * Warming knobs: bucket width, Layer-2 depth, pattern retention, how long a warmed bucket lives, and the
 * largest frame worth storing (a near-unique GROUP BY would otherwise fill the cache tier).
 */
@Builder
public record WarmingConfiguration(long bucketSeconds, int topNQueries, int maximumPatterns,
                                   Duration bucketTimeToLive, int maximumCachedRows, int fixedStepSeconds) {

    public static final Duration DEFAULT_BUCKET_TIME_TO_LIVE = Duration.ofDays(7);

    public WarmingConfiguration {
        Objects.requireNonNull(bucketTimeToLive, "bucketTimeToLive");
        if (fixedStepSeconds <= 0 || bucketSeconds <= 0 || topNQueries < 0 || maximumPatterns < 1 || maximumCachedRows < 0
                || bucketTimeToLive.isNegative() || bucketTimeToLive.isZero()) {
            throw new IllegalArgumentException("invalid warming configuration");
        }
    }

    public WarmingConfiguration(long bucketSeconds, int topNQueries, int maximumPatterns,
                                Duration bucketTimeToLive, int maximumCachedRows) {
        this(bucketSeconds, topNQueries, maximumPatterns, bucketTimeToLive, maximumCachedRows, 300);
    }

    public static WarmingConfiguration of(long bucketSeconds, int topNQueries, int maximumPatterns) {
        return new WarmingConfiguration(bucketSeconds, topNQueries, maximumPatterns,
                DEFAULT_BUCKET_TIME_TO_LIVE, Integer.MAX_VALUE);
    }
}
