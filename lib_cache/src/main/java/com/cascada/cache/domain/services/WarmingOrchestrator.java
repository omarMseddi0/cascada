package com.cascada.cache.domain.services;

import com.cascada.cache.domain.models.admin.CacheScope;
import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.models.config.WarmingConfiguration;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.key.CacheKeyFactory;
import com.cascada.cache.domain.models.query.BucketCubeBinding;
import com.cascada.cache.domain.models.query.BucketSourceBinding;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.query.PopularQuery;
import com.cascada.cache.domain.models.safety.CacheConfiguration;
import com.cascada.cache.domain.models.time.BucketMath;
import com.cascada.cache.domain.models.time.TimeRange;
import com.cascada.cache.domain.models.warming.BucketWarmTarget;
import com.cascada.cache.domain.models.warming.CertifiedWarmBucket;
import com.cascada.cache.domain.models.warming.PatternWarmingResult;
import com.cascada.cache.domain.models.warming.ResolvedWarmingQuery;
import com.cascada.cache.domain.models.warming.ValidationCheck;
import com.cascada.cache.domain.models.warming.WarmWindowRequest;
import com.cascada.cache.domain.models.warming.WarmingReport;
import com.cascada.cache.domain.ports.in.RecordQueryDemandUseCase;
import com.cascada.cache.domain.ports.in.WarmCacheUseCase;
import com.cascada.cache.domain.ports.in.WarmRecentBucketsUseCase;
import com.cascada.cache.domain.ports.out.BucketCachePort;
import com.cascada.cache.domain.ports.out.CacheAdministrationPort;
import com.cascada.cache.domain.ports.out.CoverageIndexPort;
import com.cascada.cache.domain.ports.out.GapQueryRewriterPort;
import com.cascada.cache.domain.ports.out.QueryExecutorPort;
import com.cascada.cache.domain.ports.out.QueryPopularityPort;
import com.cascada.cache.domain.ports.out.SqlCanonicalizerPort;
import com.cascada.cache.domain.services.cube.BucketSourceResolver;
import com.cascada.cache.domain.services.cube.CertifiedBucketWarming;
import com.cascada.cache.domain.services.cube.CubeShapeCatalog;
import com.cascada.cache.domain.services.hashing.QueryHashGenerator;
import com.cascada.cache.domain.services.safety.SafetyRuleRegistry;
import com.cascada.cache.domain.services.time.TimeBucketCalculator;
import com.cascada.cache.domain.services.warming.DataChangeDetector;
import com.cascada.cache.domain.services.warming.WarmingQueue;
import com.cascada.identity.domain.models.QueryHash;
import java.math.BigInteger;
import java.time.Clock;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.logging.Logger;

/**
 * The Java heir to {@code auto_warmer.py}: the <em>only</em> writer of cache buckets. It pre-computes
 * likely-to-be-hit buckets so the read path finds them already in cache. It ties together the Layer-1
 * {@link WarmingQueue} (recent misses) and the Layer-2 {@link QueryPopularityPort} (persistent top-N), and
 * warms each pattern <em>bucket by bucket</em> over the lookback window via the same gap-rewriter and Spark
 * executor the engine uses, so a warmed bucket is byte-identical to one the engine computes for a gap.
 *
 * <ul>
 *   <li><b>Complete buckets only:</b> the bucket containing "now" is live and never stored;</li>
 *   <li><b>EXISTS-skip:</b> a bucket already present is not recomputed unless the data-change canary
 *       (or an operator) forces an overwrite;</li>
 *   <li><b>Expiring writes:</b> every bucket is stored with a time-to-live, so nothing lives forever;</li>
 *   <li><b>Bounded writes:</b> a frame larger than the configured row cap is not stored;</li>
 *   <li><b>two layers, de-duplicated:</b> Layer 2 never re-warms a hash Layer 1 already did, and rebuilds
 *       canonical objects from persisted SQL after a restart.</li>
 * </ul>
 */
public final class WarmingOrchestrator implements WarmCacheUseCase, WarmRecentBucketsUseCase, RecordQueryDemandUseCase {

    private static final long SECONDS_PER_DAY = com.cascada.cache.domain.models.time.CacheTimeConstants.SECONDS_PER_DAY;

    private static final Logger LOGGER = Logger.getLogger(WarmingOrchestrator.class.getName());

    private final CertifiedBucketWarming certifiedWarming;
    private final BucketSourceResolver bucketSources;
    private final CacheAdministrationPort cacheAdministration;
    private final BucketWarmer bucketWarmer;
    private final WarmingQueue warmingQueue;
    private final QueryPopularityPort popularityTracker;
    private final CoverageIndexPort coverageIndex;
    private final SqlCanonicalizerPort canonicalizer;
    private final DataChangeDetector dataChangeDetector;
    private final CubeShapeCatalog cubeCatalog;
    private final WarmingConfiguration configuration;
    private final Clock clock;
    private boolean lastCycleSucceeded;
    private final CacheConfiguration cacheConfiguration;
    private final SafetyRuleRegistry safetyRules = SafetyRuleRegistry.defaultRegistry();
    private final Map<QueryHash, CanonicalQueryObject> canonicalRegistry = new LinkedHashMap<>();

    public WarmingOrchestrator(BucketCachePort cacheBackend, QueryExecutorPort queryExecutor,
                               GapQueryRewriterPort gapQueryRewriter, WarmingQueue warmingQueue,
                               QueryPopularityPort popularityTracker,
                               long bucketSeconds, int topNQueries) {
        this(cacheBackend, queryExecutor, gapQueryRewriter, warmingQueue, popularityTracker,
                null, bucketSeconds, topNQueries);
    }

    /** With a coverage-bitmap index (Appendix J.1): every warmed bucket also sets its coverage bit. */
    public WarmingOrchestrator(BucketCachePort cacheBackend, QueryExecutorPort queryExecutor,
                               GapQueryRewriterPort gapQueryRewriter, WarmingQueue warmingQueue,
                               QueryPopularityPort popularityTracker,
                               CoverageIndexPort coverageIndex,
                               long bucketSeconds, int topNQueries) {
        this(cacheBackend, queryExecutor, gapQueryRewriter, warmingQueue, popularityTracker,
                coverageIndex, bucketSeconds, topNQueries, 10_000);
    }

    public WarmingOrchestrator(BucketCachePort cacheBackend, QueryExecutorPort queryExecutor,
                              GapQueryRewriterPort gapQueryRewriter, WarmingQueue warmingQueue,
                              QueryPopularityPort popularityTracker, CoverageIndexPort coverageIndex,
                              long bucketSeconds, int topNQueries, int maximumPatterns) {
        this(cacheBackend, queryExecutor, gapQueryRewriter, warmingQueue, popularityTracker, coverageIndex,
                null, null, null, WarmingConfiguration.of(bucketSeconds > 0 ? bucketSeconds : SECONDS_PER_DAY,
                        Math.max(0, topNQueries), maximumPatterns), Clock.systemUTC());
    }

    /**
     * Full wiring. {@code coverageIndex}, {@code canonicalizer}, {@code dataChangeDetector} and
     * {@code cubeCatalog} are optional: without a canonicalizer Layer 2 only warms queries seen since start,
     * without a detector forced overwrites come only from operators, and without a catalog there is no cube
     * to invalidate.
     */
    public WarmingOrchestrator(BucketCachePort cacheBackend, QueryExecutorPort queryExecutor,
                               GapQueryRewriterPort gapQueryRewriter, WarmingQueue warmingQueue,
                               QueryPopularityPort popularityTracker, CoverageIndexPort coverageIndex,
                               SqlCanonicalizerPort canonicalizer, DataChangeDetector dataChangeDetector,
                               CubeShapeCatalog cubeCatalog, WarmingConfiguration configuration, Clock clock) {
        this(cacheBackend, queryExecutor, gapQueryRewriter, warmingQueue, popularityTracker, coverageIndex,
                canonicalizer, dataChangeDetector, cubeCatalog, configuration, clock, null);
    }

    /** Production wiring rechecks persisted patterns against today's cache policy. */
    public WarmingOrchestrator(BucketCachePort cacheBackend, QueryExecutorPort queryExecutor,
                               GapQueryRewriterPort gapQueryRewriter, WarmingQueue warmingQueue,
                               QueryPopularityPort popularityTracker, CoverageIndexPort coverageIndex,
                               SqlCanonicalizerPort canonicalizer, DataChangeDetector dataChangeDetector,
                               CubeShapeCatalog cubeCatalog, WarmingConfiguration configuration, Clock clock,
                               CacheConfiguration cacheConfiguration) {
        this(cacheBackend, queryExecutor, gapQueryRewriter, warmingQueue, popularityTracker, coverageIndex,
                canonicalizer, dataChangeDetector, cubeCatalog, configuration, clock, cacheConfiguration, null, null);
    }

    public WarmingOrchestrator(BucketCachePort cacheBackend, QueryExecutorPort queryExecutor,
                               GapQueryRewriterPort gapQueryRewriter, WarmingQueue warmingQueue,
                               QueryPopularityPort popularityTracker, CoverageIndexPort coverageIndex,
                               SqlCanonicalizerPort canonicalizer, DataChangeDetector dataChangeDetector,
                               CubeShapeCatalog cubeCatalog, WarmingConfiguration configuration, Clock clock,
                               CacheConfiguration cacheConfiguration,
                               CertifiedBucketWarming certifiedWarming, BucketSourceResolver bucketSources) {
        this.certifiedWarming = certifiedWarming;
        this.bucketSources = bucketSources;
        this.cacheAdministration = cacheBackend instanceof CacheAdministrationPort administration
                ? administration : null;
        this.bucketWarmer = new BucketWarmer(cacheBackend, queryExecutor, gapQueryRewriter, coverageIndex,
                configuration, certifiedWarming);
        this.warmingQueue = warmingQueue;
        this.popularityTracker = popularityTracker;
        this.coverageIndex = coverageIndex;
        this.canonicalizer = canonicalizer;
        this.dataChangeDetector = dataChangeDetector;
        this.cubeCatalog = cubeCatalog;
        this.configuration = configuration;
        this.clock = clock;
        this.cacheConfiguration = cacheConfiguration;
    }

    /**
     * The read-path hook (ported from {@code CacheManager.handle_query}'s warming vote + tracker
     * track): register the canonical so the warmer can rebuild its SQL, vote it into Layer 1, and
     * record an observation for Layer 2.
     */
    @Override
    public void recordQuery(QueryHash queryHash, CanonicalQueryObject canonicalObject) {
        rememberCanonical(queryHash, canonicalObject);
        warmingQueue.vote(queryHash);
        popularityTracker.recordObservation(queryHash, canonicalObject.physicalSql());
    }

    private void rememberCanonical(QueryHash queryHash, CanonicalQueryObject canonicalObject) {
        // The cycle lock may be held during Spark work; request observations use only this short lock.
        synchronized (canonicalRegistry) {
            canonicalRegistry.put(queryHash, canonicalObject);
            if (canonicalRegistry.size() > configuration.maximumPatterns()) {
                var oldest = canonicalRegistry.keySet().iterator();
                oldest.next();
                oldest.remove();
            }
        }
    }

    private Optional<CanonicalQueryObject> findCanonicalQuery(QueryHash queryHash) {
        synchronized (canonicalRegistry) {
            return Optional.ofNullable(canonicalRegistry.get(queryHash));
        }
    }

    /**
     * The scheduled cycle: warm every complete bucket of the lookback window, first asking the data-change
     * canary whether already-cached history moved. The validation window leaves out the oldest bucket (it
     * is about to slide out), the live bucket and the bucket before it (late data still lands there).
     */
    @Override
    public synchronized WarmingReport warmLookbackWindow(long nowSeconds, Duration lookback) {
        long bucketSeconds = configuration.bucketSeconds();
        long currentBucketStart = BucketMath.floor(nowSeconds, bucketSeconds);
        long lookbackSeconds = lookback.toSeconds();
        long todayStart = BucketMath.floor(nowSeconds, SECONDS_PER_DAY);
        boolean wholeDays = lookbackSeconds % SECONDS_PER_DAY == 0;
        long warmStart = (wholeDays ? todayStart : nowSeconds) - lookbackSeconds;
        long start = BucketMath.floor(warmStart, bucketSeconds);
        long end = currentBucketStart - 1;
        if (end < start) {
            return new WarmingReport(0, 0, 0);
        }
        if (dataChangeDetector != null && dataChangeDetector.validatesBuckets()) {
            ensureWarmWindowWithinLimit(start, end);
            return warmValidatedBuckets(new TimeRange(start, end), bucketSeconds);
        }
        // Include the newest completed bucket before it can enter a later baseline.
        ValidationCheck check = dataChangeDetector == null ? null : dataChangeDetector.check(new TimeRange(start, end));
        boolean refreshHistory = check != null && check.changed();
        if (refreshHistory) {
            ensureWarmWindowWithinLimit(start, end);
            invalidateHistoryBeforeWarming();
        }
        WarmingReport report = warmCycle(warmStart, end, refreshHistory);
        if (check != null && lastCycleSucceeded) {
            dataChangeDetector.acknowledge(check);
        }
        return report;
    }

    private WarmingReport warmValidatedBuckets(TimeRange window, long bucketSeconds) {
        if (cacheAdministration == null) {
            throw new IllegalStateException("Bucket validation requires scoped cache invalidation");
        }
        ValidationCheck check = dataChangeDetector.checkBuckets(window, bucketSeconds);
        if (check.nextBaseline().isEmpty()) {
            return new WarmingReport(0, 0, 0);
        }

        if (check.requiresFullRefresh()) {
            invalidateHistoryBeforeWarming();
        } else {
            invalidateBuckets(check.changedBuckets(), bucketSeconds);
        }
        Map<QueryHash, Set<Long>> writes = new LinkedHashMap<>();
        try {
            WarmingReport report = warmCycle(window.startTimestampSeconds(), window.endTimestampSeconds(),
                    check.requiresFullRefresh(), writes);
            Optional<Set<Long>> recheck = dataChangeDetector.changesDuringWarming(
                    check.nextBaseline().orElseThrow(), bucketSeconds);
            if (recheck.isEmpty()) {
                // We cannot verify what was written during this cycle. Keep the previous baseline.
                return discardUnverifiedWrites(report, writes, writtenBuckets(writes), bucketSeconds);
            }
            WarmingReport verified = discardUnverifiedWrites(report, writes, recheck.orElseThrow(), bucketSeconds);
            // Save the pre-warm signatures only. A later signature for an evicted bucket must
            // remain a difference until that bucket has been rebuilt.
            if (lastCycleSucceeded) {
                dataChangeDetector.acknowledge(check);
            }
            return verified;
        } catch (RuntimeException failure) {
            try {
                invalidateBuckets(writtenBuckets(writes), bucketSeconds);
            } catch (RuntimeException invalidationFailure) {
                failure.addSuppressed(invalidationFailure);
            }
            writes.keySet().forEach(warmingQueue::vote);
            throw failure;
        }
    }

    private WarmingReport discardUnverifiedWrites(WarmingReport report, Map<QueryHash, Set<Long>> writes,
                                                   Set<Long> buckets, long bucketSeconds) {
        if (buckets.isEmpty()) {
            return report;
        }
        invalidateBuckets(buckets, bucketSeconds);
        writes.keySet().forEach(warmingQueue::vote);
        int retainedPatterns = 0;
        int discarded = 0;
        for (var written : writes.values()) {
            int before = written.size();
            written.removeAll(buckets);
            discarded += before - written.size();
            if (!written.isEmpty()) retainedPatterns++;
        }
        return WarmingReport.builder()
                .patternsWarmed(retainedPatterns)
                .bucketsWarmed(report.bucketsWarmed() - discarded)
                .bucketsSkipped(report.bucketsSkipped() + discarded)
                .build();
    }

    private static Set<Long> writtenBuckets(Map<QueryHash, Set<Long>> writes) {
        Set<Long> buckets = new LinkedHashSet<>();
        writes.values().forEach(buckets::addAll);
        return buckets;
    }

    private void invalidateBuckets(Set<Long> buckets, long bucketSeconds) {
        if (buckets.isEmpty()) {
            return;
        }
        cacheAdministration.flush(CacheScope.forBuckets(bucketSeconds, buckets));
        // Cube windows can span several buckets. The Valkey revision also fences older readers.
        if (cubeCatalog != null) {
            cubeCatalog.clear();
        }
    }

    @Override
    public WarmingReport warmRequestedWindow(WarmWindowRequest request) {
        return warmCycle(request.startTimestampSeconds(), request.endTimestampSeconds(), request.forceOverwrite());
    }

    /**
     * One warming cycle over {@code [warmStartTs, warmEndTs]} — Layer 1 then Layer 2, de-duplicated. The
     * window is clamped to buckets that have finished, whatever end the caller asked for.
     */
    public synchronized WarmingReport warmCycle(long warmStartTimestampSeconds, long requestedWarmEndTimestampSeconds,
                                   boolean forceOverwrite) {
        return warmCycle(warmStartTimestampSeconds, requestedWarmEndTimestampSeconds, forceOverwrite, null);
    }

    private WarmingReport warmCycle(long warmStartTimestampSeconds, long requestedWarmEndTimestampSeconds,
                                    boolean forceOverwrite, Map<QueryHash, Set<Long>> writes) {
        lastCycleSucceeded = false;
        boolean patternsSucceeded = true;
        long nowSeconds = clock.instant().getEpochSecond();
        long warmEndTimestampSeconds = Math.min(requestedWarmEndTimestampSeconds,
                BucketMath.floor(nowSeconds, configuration.bucketSeconds()) - 1);
        // Manual replacement is scoped to the selected keys in BucketWarmer.
        if (warmEndTimestampSeconds < warmStartTimestampSeconds) {
            return new WarmingReport(0, 0, 0);
        }
        // LAYER 1: recent patterns voted by the read path.
        List<QueryHash> layer1 = warmingQueue.consumeAll();
        try {
            var toWarm = collectWarmingQueries(layer1);
            int patternsWarmed = 0;
            int bucketsWarmed = 0;
            int bucketsSkipped = 0;
            for (Map.Entry<QueryHash, CanonicalQueryObject> entry : toWarm.entrySet()) {
                QueryCancellation.requireCurrentActive();
                try {
                    Set<Long> written = writes == null ? null
                            : writes.computeIfAbsent(entry.getKey(), ignored -> new LinkedHashSet<>());
                    PatternWarmingResult result = warmSinglePattern(entry.getKey(), entry.getValue(),
                            warmStartTimestampSeconds, warmEndTimestampSeconds, forceOverwrite, written);
                    if (result.bucketsWarmed() > 0) patternsWarmed++;
                    bucketsWarmed += result.bucketsWarmed();
                    bucketsSkipped += result.bucketsSkipped();
                } catch (RuntimeException failure) {
                    // A bad pattern must not discard itself or prevent later patterns from warming.
                    QueryCancellation.rethrowIfCancelled(failure);
                    patternsSucceeded = false;
                    warmingQueue.vote(entry.getKey());
                    LOGGER.warning("warming failed for query hash " + entry.getKey() + " ("
                            + failure.getClass().getSimpleName() + "); it was returned to the queue");
                }
            }
            lastCycleSucceeded = patternsSucceeded;
            if (writes != null) {
                // A failed pattern can have written earlier buckets before failing.
                patternsWarmed = Math.toIntExact(writes.values().stream().filter(set -> !set.isEmpty()).count());
                bucketsWarmed = writes.values().stream().mapToInt(Set::size).sum();
            }
            return WarmingReport.builder()
                    .patternsWarmed(patternsWarmed)
                    .bucketsWarmed(bucketsWarmed)
                    .bucketsSkipped(bucketsSkipped)
                    .build();
        } catch (RuntimeException setupFailure) {
            // Failures while constructing the work set happen after consumeAll drained Layer 1.
            layer1.forEach(warmingQueue::vote);
            throw setupFailure;
        }
    }

    private Map<QueryHash, CanonicalQueryObject> collectWarmingQueries(List<QueryHash> recent) {
        Map<QueryHash, CanonicalQueryObject> queries = new LinkedHashMap<>();
        recent.forEach(hash -> findCanonicalQuery(hash).ifPresent(query -> queries.put(hash, query)));
        // Persisted SQL may produce a different hash under the current canonicalizer.
        popularityTracker.topByPopularity(configuration.topNQueries()).stream()
                .filter(popular -> !queries.containsKey(popular.queryHash()))
                .map(this::resolveCanonicalQuery)
                .flatMap(Optional::stream)
                .forEachOrdered(resolved -> {
                    rememberCanonical(resolved.queryHash(), resolved.canonical());
                    queries.putIfAbsent(resolved.queryHash(), resolved.canonical());
                });
        return queries;
    }

    private void invalidateHistoryBeforeWarming() {
        if (cubeCatalog != null) {
            cubeCatalog.clear();
        }
        if (cacheAdministration != null) {
            // A canary change applies to cached history, including patterns outside today's top-N.
            cacheAdministration.flush(CacheScope.everything());
            if (coverageIndex != null) {
                coverageIndex.clear();
            }
        }
    }

    /** Queries seen since start come from the registry; anything older is rebuilt from its persisted SQL. */
    private Optional<ResolvedWarmingQuery> resolveCanonicalQuery(PopularQuery popularQuery) {
        return findCanonicalQuery(popularQuery.queryHash())
                .map(canonical -> new ResolvedWarmingQuery(popularQuery.queryHash(), canonical))
                .or(() -> Optional.ofNullable(canonicalizer).flatMap(parser -> canonicalize(parser, popularQuery))
                        .map(canonical -> new ResolvedWarmingQuery(new QueryHashGenerator()
                                .generateQueryHash(canonical, configuration.fixedStepSeconds()), canonical)));
    }

    private Optional<CanonicalQueryObject> canonicalize(SqlCanonicalizerPort parser, PopularQuery popularQuery) {
        try {
            return Optional.of(parser.canonicalize(popularQuery.physicalSql()));
        } catch (RuntimeException unsupported) {
            QueryCancellation.rethrowIfCancelled(unsupported);
            if (LOGGER.isLoggable(java.util.logging.Level.FINE)) {
                LOGGER.fine("popular query " + popularQuery.queryHash() + " can no longer be canonicalised; skipping");
            }
            return Optional.empty();
        }
    }

    /** Warm a single pattern's buckets, ported from {@code _warm_single_pattern_sequential}. */
    public PatternWarmingResult warmSinglePattern(QueryHash queryHash, CanonicalQueryObject canonicalObject,
                                                  long warmStartTimestampSeconds, long warmEndTimestampSeconds,
                                                  boolean forceOverwrite) {
        return warmSinglePattern(queryHash, canonicalObject, warmStartTimestampSeconds, warmEndTimestampSeconds,
                forceOverwrite, null);
    }

    private PatternWarmingResult warmSinglePattern(QueryHash queryHash, CanonicalQueryObject canonicalObject,
                                                   long warmStartTimestampSeconds, long warmEndTimestampSeconds,
                                                   boolean forceOverwrite, Set<Long> written) {
        if (cacheConfiguration != null && !safetyRules.permitsWarming(
                safetyRules.findAllBypassReasons(canonicalObject, cacheConfiguration), cacheConfiguration)) {
            return new PatternWarmingResult(0, 0);
        }
        if (warmEndTimestampSeconds < warmStartTimestampSeconds) {
            return new PatternWarmingResult(0, 0);
        }
        long bucketSeconds = configuration.bucketSeconds();
        BigInteger width = BigInteger.valueOf(bucketSeconds);
        BigInteger minimumTimestamp = BigInteger.valueOf(Long.MIN_VALUE);
        BigInteger maximumTimestamp = BigInteger.valueOf(Long.MAX_VALUE);
        BigInteger firstBucketStart = BucketMath.floor(BigInteger.valueOf(warmStartTimestampSeconds), width);
        BigInteger firstBucketEnd = firstBucketStart.add(width).subtract(BigInteger.ONE);
        if (firstBucketEnd.compareTo(BigInteger.valueOf(warmEndTimestampSeconds)) > 0) {
            return new PatternWarmingResult(0, 0);
        }
        if (firstBucketStart.compareTo(minimumTimestamp) < 0) {
            firstBucketStart = firstBucketStart.add(width); // the unrepresentable edge can never be keyed
        }
        if (firstBucketStart.compareTo(maximumTimestamp) > 0) {
            return new PatternWarmingResult(0, 0);
        }
        long firstRepresentableBucketStart = firstBucketStart.longValueExact();
        ensureWarmWindowWithinLimit(firstRepresentableBucketStart, warmEndTimestampSeconds);
        if (certifiedWarming == null && bucketSources != null
                && bucketSources.hasNonIntegralTime(canonicalObject.physicalSql())) {
            return new PatternWarmingResult(0, 0);
        }
        BucketSourceBinding source = certifiedWarming == null ? null
                : certifiedWarming.warmSource(canonicalObject.physicalSql()).orElse(null);
        if (certifiedWarming != null && source == null) {
            return new PatternWarmingResult(0, 0);
        }
        Optional<BucketCubeBinding> binding = source == null ? Optional.empty()
                : certifiedWarming.bindWarmBucket(canonicalObject, source.source());
        int bucketsWarmed = 0;
        int bucketsSkipped = 0;
        // README caveat 1: warm only COMPLETE buckets. The bucket key claims the FULL window
        // [bucketStart, bucketStart + bucketSeconds - 1]; storing a frame truncated at warmEnd under
        // that key would permanently undercount. The trailing partial bucket is simply not warmed;
        // the read path computes it live as a gap, exactly as on any miss.
        long currentBucketStart = firstRepresentableBucketStart;
        while (true) {
            QueryCancellation.requireCurrentActive();
            long bucketEnd;
            try {
                bucketEnd = Math.addExact(currentBucketStart, bucketSeconds - 1);
            } catch (ArithmeticException outsideLongDomain) {
                break; // This bucket extends beyond the representable timestamp domain.
            }
            if (bucketEnd > warmEndTimestampSeconds) {
                break;
            }
            if (source != null && (bucketEnd == Long.MAX_VALUE
                    || bucketEnd >= BucketMath.floor(clock.instant().getEpochSecond(), bucketSeconds))) {
                break;
            }
            Optional<CertifiedWarmBucket> certification = source == null ? Optional.empty()
                    : certifiedWarming.certifyWarmBucket(source,
                            new CubeInterval(currentBucketStart, Math.incrementExact(bucketEnd)), binding);
            if (source != null && certification.isEmpty()) {
                bucketsSkipped++;
            } else if (bucketWarmer.warmBucket(queryHash, canonicalObject,
                    warmTarget(queryHash, new TimeRange(currentBucketStart, bucketEnd), certification), forceOverwrite)) {
                if (written != null) {
                    written.add(currentBucketStart);
                }
                bucketsWarmed++;
            } else {
                bucketsSkipped++;
            }
            try {
                currentBucketStart = Math.addExact(currentBucketStart, bucketSeconds);
            } catch (ArithmeticException outsideLongDomain) {
                break;
            }
        }
        return new PatternWarmingResult(bucketsWarmed, bucketsSkipped);
    }

    private BucketWarmTarget warmTarget(QueryHash queryHash, TimeRange range, Optional<CertifiedWarmBucket> certification) {
        long bucketSeconds = configuration.bucketSeconds();
        long bucketStart = range.startTimestampSeconds();
        String key = certification.map(bucket -> CacheKeyFactory.buildCertifiedBucketKey(
                        queryHash, bucketStart, bucketSeconds, bucket.certificate()))
                .orElseGet(() -> CacheKeyFactory.buildBucketKey(queryHash, bucketStart, bucketSeconds));
        return new BucketWarmTarget(key, range, certification);
    }

    private void ensureWarmWindowWithinLimit(long startSeconds, long endSeconds) {
        TimeBucketCalculator.requireEnumerableWindow(startSeconds, endSeconds, configuration.bucketSeconds());
    }

    /** Diagnostic: the hashes currently known to the warmer (registered via {@link #recordQuery}). */
    public Set<QueryHash> knownQueryHashes() {
        synchronized (canonicalRegistry) {
            return new LinkedHashSet<>(canonicalRegistry.keySet());
        }
    }
}
