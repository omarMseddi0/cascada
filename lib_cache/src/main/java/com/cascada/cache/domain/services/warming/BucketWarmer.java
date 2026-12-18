package com.cascada.cache.domain.services.warming;

import com.cascada.cache.domain.models.config.WarmingConfiguration;
import com.cascada.cache.domain.models.frame.ColumnType;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.time.GapPlan;
import com.cascada.cache.domain.models.warming.BucketWarmTarget;
import com.cascada.cache.domain.ports.out.BucketCachePort;
import com.cascada.cache.domain.ports.out.CoverageIndexPort;
import com.cascada.cache.domain.ports.out.GapQueryRewriterPort;
import com.cascada.cache.domain.ports.out.QueryExecutorPort;
import com.cascada.cache.domain.services.cube.CertifiedBucketWarming;
import com.cascada.cache.domain.services.merge.SparkAverage;
import com.cascada.identity.domain.models.QueryHash;
import java.util.ConcurrentModificationException;
import java.util.List;
import java.util.Optional;
import java.util.logging.Logger;

/** Owns the side effects for warming a single bucket. */
final class BucketWarmer {
    private static final Logger LOGGER = Logger.getLogger(WarmingOrchestrator.class.getName());
    private final BucketCachePort cacheBackend;
    private final QueryExecutorPort queryExecutor;
    private final GapQueryRewriterPort gapQueryRewriter;
    private final CoverageIndexPort coverageIndex;
    private final WarmingConfiguration configuration;
    private final CertifiedBucketWarming certifiedWarming;

    BucketWarmer(BucketCachePort cacheBackend, QueryExecutorPort queryExecutor, GapQueryRewriterPort gapQueryRewriter,
                 CoverageIndexPort coverageIndex, WarmingConfiguration configuration, CertifiedBucketWarming certifiedWarming) {
        this.cacheBackend = cacheBackend;
        this.queryExecutor = queryExecutor;
        this.gapQueryRewriter = gapQueryRewriter;
        this.coverageIndex = coverageIndex;
        this.configuration = configuration;
        this.certifiedWarming = certifiedWarming;
    }

    boolean warmBucket(QueryHash queryHash, CanonicalQueryObject query, BucketWarmTarget target, boolean forceOverwrite) {
        String key = target.key();
        long bucketStart = target.range().startTimestampSeconds();
        long bucketSeconds = configuration.bucketSeconds();
        if (forceOverwrite) {
            cacheBackend.evict(key);
            if (coverageIndex != null) coverageIndex.markEvicted(queryHash, bucketSeconds, bucketStart);
        }
        // Valkey is authoritative. A positive bitmap bit can outlive an eviction.
        if (!forceOverwrite && isAlreadyWarmed(target)) {
            if (coverageIndex != null) coverageIndex.markCached(queryHash, bucketSeconds, bucketStart);
            return false;
        }
        return computeAndStoreBucket(queryHash, query, target);
    }

    /**
     * Computes one complete bucket and stores it with its time-to-live. Empty results are stored too (a
     * cached empty frame is a valid "no data that day" hit); frames above the row cap are not, so a
     * near-unique GROUP BY keeps being answered by Spark instead of filling the cache tier.
     */
    private boolean computeAndStoreBucket(QueryHash queryHash, CanonicalQueryObject query, BucketWarmTarget target) {
        String key = target.key();
        long bucketStart = target.range().startTimestampSeconds();
        Optional<String> generation = cacheBackend.warmingGeneration();
        GapPlan gap = GapPlan.builder()
                .head(Optional.empty())
                .body(List.of())
                .tail(Optional.of(target.range()))
                .build();
        String bucketSql = gapQueryRewriter.buildStorageQuery(query.physicalSql(), gap, configuration.fixedStepSeconds());
        ResultFrame frame;
        var certification = target.certification();
        if (certification.isEmpty()) {
            frame = queryExecutor.execute(bucketSql);
        } else {
            var certified = certifiedWarming.computeBucket(bucketSql, certification.orElseThrow());
            if (certified.isEmpty()) return false;
            frame = certified.orElseThrow();
        }
        frame = query.bucketLayout().store(frame);
        boolean decimalComposite = !query.metadata().compositeAliases().isEmpty()
                && frame.columnTypes().containsValue(ColumnType.DECIMAL);
        if (frame.hasLossyStrings() || decimalComposite || frame.rowCount() > configuration.maximumCachedRows()) {
            cacheBackend.evict(key);
            if (coverageIndex != null) coverageIndex.markEvicted(queryHash, configuration.bucketSeconds(), bucketStart);
            if (LOGGER.isLoggable(java.util.logging.Level.FINE)) {
                String reason = frame.hasLossyStrings() ? "source string bytes cannot be represented faithfully"
                        : decimalComposite ? "decimal composite aggregates are not cacheable"
                        : frame.rowCount() + " rows, above the cache row cap";
                LOGGER.fine("bucket " + key + " not stored: " + reason);
            }
            return false;
        }
        frame = SparkAverage.compactBucket(frame);
        if (generation.isPresent()) {
            boolean indexed = certification.filter(bucket -> bucket.cubeBinding().isPresent()).isPresent();
            boolean stored = indexed
                    ? certifiedWarming.publishCubeBucket(key, frame, configuration.bucketTimeToLive(),
                            generation.orElseThrow(), certification.orElseThrow())
                    : cacheBackend.storeForGeneration(key, frame, configuration.bucketTimeToLive(), generation.orElseThrow());
            if (!stored) {
                throw new ConcurrentModificationException("cache invalidated while the Spark bucket was being computed");
            }
        } else {
            cacheBackend.store(key, frame, configuration.bucketTimeToLive());
        }
        if (coverageIndex != null) {
            coverageIndex.markCached(queryHash, configuration.bucketSeconds(), bucketStart);
        }
        return true;
    }

    private boolean isAlreadyWarmed(BucketWarmTarget target) {
        String key = target.key();
        if (target.certification().flatMap(bucket -> bucket.cubeBinding()).isPresent()) {
            return certifiedWarming.isPublished(key);
        }
        List<Boolean> presence = cacheBackend.existsForKeys(List.of(key));
        return !presence.isEmpty() && Boolean.TRUE.equals(presence.get(0));
    }
}
