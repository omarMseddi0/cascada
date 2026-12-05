package com.cascada.cache.domain.models.key;

import com.cascada.identity.domain.models.QueryHash;

/**
 * Builds cache keys using the established bucket wire format:
 * {@code QC:V4:B<bucketSeconds>:<queryHash>:<bucketStartTs>}.
 */
public final class CacheKeyFactory {

    private CacheKeyFactory() {
    }

    /** Ported from {@code build_cache_key(query_hash, bucket_start_ts, bucket_seconds)}. */
    public static String buildBucketKey(QueryHash queryHash, long bucketStartTimestampSeconds, long bucketSeconds) {
        return CacheKeyConstants.CACHE_KEY_PREFIX
                + ":B" + bucketSeconds
                + ":" + queryHash.value()
                + ":" + bucketStartTimestampSeconds;
    }

    /** Distinguishes certified buckets from old buckets and other source or access populations. */
    public static String buildCertifiedBucketKey(QueryHash queryHash, long start, long width, String certificate) {
        return CacheKeyConstants.CACHE_KEY_PREFIX + ":B" + width + ":" + queryHash.value()
                + ":cert:" + java.util.Objects.requireNonNull(certificate) + ":" + start;
    }
}
