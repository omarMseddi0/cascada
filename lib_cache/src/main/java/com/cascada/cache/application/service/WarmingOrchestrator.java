package com.cascada.cache.application.service;

import com.cascada.cache.application.model.query.BucketCubeBinding;
import com.cascada.cache.application.model.query.BucketSourceBinding;
import com.cascada.cache.application.model.warming.ResolvedWarmingQuery;
import com.cascada.cache.application.model.config.WarmingConfiguration;
import com.cascada.cache.application.execution.QueryCancellation;
import com.cascada.cache.application.port.in.WarmCacheUseCase;
import com.cascada.cache.application.port.out.BucketCachePort;
import com.cascada.cache.application.port.out.CacheAdministrationPort;
import com.cascada.cache.application.port.out.CoverageIndexPort;
import com.cascada.cache.application.port.out.GapQueryRewriterPort;
import com.cascada.cache.application.port.out.QueryExecutorPort;
import com.cascada.cache.application.port.out.LatestQueryExecutorPort;
import com.cascada.cache.application.port.out.QueryPopularityPort;
import com.cascada.cache.application.port.out.SqlCanonicalizerPort;
import com.cascada.cache.application.model.warming.PatternWarmingResult;
import com.cascada.cache.application.model.warming.WarmingReport;
import com.cascada.cache.application.model.warming.ValidationCheck;
import com.cascada.cache.application.service.cube.CubeShapeCatalog;
import com.cascada.cache.application.service.cube.BucketSourceResolver;
import com.cascada.cache.application.service.cube.ExactCubeExecution;
import com.cascada.cache.application.service.hashing.QueryHashGenerator;
import com.cascada.cache.application.service.safety.SafetyRuleRegistry;
import com.cascada.cache.domain.model.safety.CacheConfiguration;
import com.cascada.cache.domain.model.cube.CubeInterval;
import com.cascada.cache.application.service.time.TimeBucketCalculator;
import com.cascada.cache.application.service.warming.DataChangeDetector;
import com.cascada.cache.application.service.warming.WarmingQueue;
import com.cascada.cache.domain.admin.CacheScope;
import com.cascada.cache.domain.frame.ColumnType;
import com.cascada.cache.domain.frame.ResultFrame;
import com.cascada.cache.domain.key.CacheKeyFactory;
import com.cascada.cache.domain.model.query.CanonicalQueryObject;
import com.cascada.cache.domain.model.query.PopularQuery;
import com.cascada.cache.domain.time.BucketMath;
import com.cascada.cache.domain.model.time.GapPlan;
import com.cascada.cache.domain.model.time.TimeRange;
import com.cascada.identity.domain.model.QueryHash;
import java.math.BigInteger;
import java.time.Clock;
import java.time.Duration;
import java.util.ConcurrentModificationException;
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
public final class WarmingOrchestrator implements WarmCacheUseCase {

    private static final long SECONDS_PER_DAY = com.cascada.cache.domain.time.CacheTimeConstants.SECONDS_PER_DAY;

    private static final Logger LOGGER = Logger.getLogger(WarmingOrchestrator.class.getName());

    private final ExactCubeExecution exactCube;
    private final BucketSourceResolver bucketSources;
    private final BucketCachePort cacheBackend;
    private final CacheAdministrationPort cacheAdministration;
    private final QueryExecutorPort sparkExecutor;
    private final GapQueryRewriterPort gapQueryRewriter;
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

    public WarmingOrchestrator(BucketCachePort cacheBackend, QueryExecutorPort sparkExecutor,
                               GapQueryRewriterPort gapQueryRewriter, WarmingQueue warmingQueue,
                               QueryPopularityPort popularityTracker,
                               long bucketSeconds, int topNQueries) {
        this(cacheBackend, sparkExecutor, gapQueryRewriter, warmingQueue, popularityTracker,
                null, bucketSeconds, topNQueries);
    }

    /** With a coverage-bitmap index (Appendix J.1): every warmed bucket also sets its coverage bit. */
    public WarmingOrchestrator(BucketCachePort cacheBackend, QueryExecutorPort sparkExecutor,
                               GapQueryRewriterPort gapQueryRewriter, WarmingQueue warmingQueue,
                               QueryPopularityPort popularityTracker,
                               CoverageIndexPort coverageIndex,
                               long bucketSeconds, int topNQueries) {
        this(cacheBackend, sparkExecutor, gapQueryRewriter, warmingQueue, popularityTracker,
                coverageIndex, bucketSeconds, topNQueries, 10_000);
    }

    public WarmingOrchestrator(BucketCachePort cacheBackend, QueryExecutorPort sparkExecutor,
                              GapQueryRewriterPort gapQueryRewriter, WarmingQueue warmingQueue,
                              QueryPopularityPort popularityTracker, CoverageIndexPort coverageIndex,
                              long bucketSeconds, int topNQueries, int maximumPatterns) {
        this(cacheBackend, sparkExecutor, gapQueryRewriter, warmingQueue, popularityTracker, coverageIndex,
                null, null, null, WarmingConfiguration.of(bucketSeconds > 0 ? bucketSeconds : SECONDS_PER_DAY,
                        Math.max(0, topNQueries), maximumPatterns), Clock.systemUTC());
    }

    /**
     * Full wiring. {@code coverageIndex}, {@code canonicalizer}, {@code dataChangeDetector} and
     * {@code cubeCatalog} are optional: without a canonicalizer Layer 2 only warms queries seen since start,
     * without a detector forced overwrites come only from operators, and without a catalog there is no cube
     * to invalidate.
     */
    public WarmingOrchestrator(BucketCachePort cacheBackend, QueryExecutorPort sparkExecutor,
                               GapQueryRewriterPort gapQueryRewriter, WarmingQueue warmingQueue,
                               QueryPopularityPort popularityTracker, CoverageIndexPort coverageIndex,
                               SqlCanonicalizerPort canonicalizer, DataChangeDetector dataChangeDetector,
                               CubeShapeCatalog cubeCatalog, WarmingConfiguration configuration, Clock clock) {
        this(cacheBackend, sparkExecutor, gapQueryRewriter, warmingQueue, popularityTracker, coverageIndex,
                canonicalizer, dataChangeDetector, cubeCatalog, configuration, clock, null);
    }

    /** Production wiring rechecks persisted patterns against today's cache policy. */
    public WarmingOrchestrator(BucketCachePort cacheBackend, QueryExecutorPort sparkExecutor,
                               GapQueryRewriterPort gapQueryRewriter, WarmingQueue warmingQueue,
                               QueryPopularityPort popularityTracker, CoverageIndexPort coverageIndex,
                               SqlCanonicalizerPort canonicalizer, DataChangeDetector dataChangeDetector,
                               CubeShapeCatalog cubeCatalog, WarmingConfiguration configuration, Clock clock,
                               CacheConfiguration cacheConfiguration) {
        this(cacheBackend, sparkExecutor, gapQueryRewriter, warmingQueue, popularityTracker, coverageIndex,
                canonicalizer, dataChangeDetector, cubeCatalog, configuration, clock, cacheConfiguration, null, null);
    }

    public WarmingOrchestrator(BucketCachePort cacheBackend, QueryExecutorPort sparkExecutor,
                               GapQueryRewriterPort gapQueryRewriter, WarmingQueue warmingQueue,
                               QueryPopularityPort popularityTracker, CoverageIndexPort coverageIndex,
                               SqlCanonicalizerPort canonicalizer, DataChangeDetector dataChangeDetector,
                               CubeShapeCatalog cubeCatalog, WarmingConfiguration configuration, Clock clock,
                               CacheConfiguration cacheConfiguration,
                               ExactCubeExecution exactCube, BucketSourceResolver bucketSources) {
        this.exactCube = exactCube;
        this.bucketSources = bucketSources;
        this.cacheBackend = cacheBackend;
        this.cacheAdministration = cacheBackend instanceof CacheAdministrationPort administration
                ? administration : null;
        this.sparkExecutor = sparkExecutor;
        this.gapQueryRewriter = gapQueryRewriter;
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
        long validationStart = wholeDays ? todayStart - lookbackSeconds + SECONDS_PER_DAY
                : BucketMath.floor(warmStart, bucketSeconds) + bucketSeconds;
        long validationEnd = wholeDays ? todayStart - SECONDS_PER_DAY - 1 : currentBucketStart - bucketSeconds - 1;
        if (dataChangeDetector != null && dataChangeDetector.validatesBuckets()) {
            long start = BucketMath.floor(warmStart, bucketSeconds);
            long end = currentBucketStart - 1;
            if (end < start) return new WarmingReport(0, 0, 0);
            ensureWarmWindowWithinLimit(start, end);
            return warmValidatedBuckets(new TimeRange(start, end), bucketSeconds);
        }
        ValidationCheck check = dataChangeDetector != null && validationEnd >= validationStart
                ? dataChangeDetector.check(new TimeRange(validationStart, validationEnd)) : null;
        WarmingReport report = warmCycle(warmStart, currentBucketStart - 1, check != null && check.changed());
        if (check != null && lastCycleSucceeded) dataChangeDetector.acknowledge(check);
        return report;
    }

    private WarmingReport warmValidatedBuckets(TimeRange window, long bucketSeconds) {
        if (cacheAdministration == null) {
            throw new IllegalStateException("Bucket validation requires scoped cache invalidation");
        }
        ValidationCheck check = dataChangeDetector.checkBuckets(window, bucketSeconds);
        if (check.nextBaseline().isEmpty()) return new WarmingReport(0, 0, 0);

        invalidateBuckets(check.changedBuckets(), bucketSeconds);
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
            if (lastCycleSucceeded) dataChangeDetector.acknowledge(check);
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
        if (buckets.isEmpty()) return report;
        invalidateBuckets(buckets, bucketSeconds);
        writes.keySet().forEach(warmingQueue::vote);
        int discarded = Math.toIntExact(writes.values().stream().flatMap(Set::stream)
                .filter(buckets::contains).count());
        return new WarmingReport(report.patternsWarmed(), report.bucketsWarmed() - discarded,
                report.bucketsSkipped() + discarded);
    }

    private static Set<Long> writtenBuckets(Map<QueryHash, Set<Long>> writes) {
        Set<Long> buckets = new LinkedHashSet<>();
        writes.values().forEach(buckets::addAll);
        return buckets;
    }

    private void invalidateBuckets(Set<Long> buckets, long bucketSeconds) {
        if (buckets.isEmpty()) return;
        cacheAdministration.flush(CacheScope.forBuckets(bucketSeconds, buckets));
        // Cube windows can span several buckets. The Valkey revision also fences older readers.
        if (cubeCatalog != null) cubeCatalog.clear();
    }

    /**
     * One warming cycle over {@code [warmStartTs, warmEndTs]} — Layer 1 then Layer 2, de-duplicated. The
     * window is clamped to buckets that have finished, whatever end the caller asked for.
     */
    @Override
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
        if (forceOverwrite) {
            invalidateHistoryBeforeWarming();
        }
        // LAYER 1: recent patterns voted by the read path.
        List<QueryHash> layer1 = warmingQueue.consumeAll();
        try {
            Map<QueryHash, CanonicalQueryObject> toWarm = new LinkedHashMap<>();
            layer1.forEach(hash -> findCanonicalQuery(hash).ifPresent(canonical -> toWarm.put(hash, canonical)));
            // LAYER 2: persistent top-N popular queries, skipping anything Layer 1 already covered.
            popularityTracker.topByPopularity(configuration.topNQueries()).stream()
                    .filter(popularQuery -> !toWarm.containsKey(popularQuery.queryHash()))
                    .forEach(popularQuery -> resolveCanonicalQuery(popularQuery)
                            .ifPresent(resolved -> {
                                rememberCanonical(resolved.queryHash(), resolved.canonical());
                                toWarm.putIfAbsent(resolved.queryHash(), resolved.canonical());
                            }));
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
                    patternsWarmed++;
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
                bucketsWarmed = writes.values().stream().mapToInt(Set::size).sum();
            }
            return new WarmingReport(patternsWarmed, bucketsWarmed, bucketsSkipped);
        } catch (RuntimeException setupFailure) {
            // Failures while constructing the work set happen after consumeAll drained Layer 1.
            layer1.forEach(warmingQueue::vote);
            throw setupFailure;
        }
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
        if (exactCube == null && bucketSources != null
                && bucketSources.hasNonIntegralTime(canonicalObject.physicalSql())) {
            return new PatternWarmingResult(0, 0);
        }
        BucketSourceBinding source = exactCube == null ? null
                : exactCube.warmSource(canonicalObject.physicalSql()).orElse(null);
        if (exactCube != null && source == null) return new PatternWarmingResult(0, 0);
        Optional<BucketCubeBinding> binding = source == null ? Optional.empty()
                : exactCube.bindWarmBucket(canonicalObject.physicalSql(), source.source());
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
                    || bucketEnd >= BucketMath.floor(clock.instant().getEpochSecond(), bucketSeconds))) break;
            CubeInterval interval = source == null ? null : new CubeInterval(currentBucketStart, Math.incrementExact(bucketEnd));
            String certificate = source == null ? null : exactCube.certificate(source, interval).orElse(null);
            String key = source == null ? CacheKeyFactory.buildBucketKey(queryHash, currentBucketStart, bucketSeconds)
                    : certificate == null ? null
                    : CacheKeyFactory.buildCertifiedBucketKey(queryHash, currentBucketStart, bucketSeconds, certificate);
            if (key == null) {
                bucketsSkipped++;
            } else if (warmBucket(queryHash, canonicalObject, currentBucketStart, bucketEnd, forceOverwrite,
                    key, interval, certificate, source, binding)) {
                if (written != null) written.add(currentBucketStart);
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

    private boolean warmBucket(QueryHash queryHash, CanonicalQueryObject canonicalObject, long bucketStart,
                               long bucketEnd, boolean forceOverwrite, String key, CubeInterval interval,
                               String certificate, BucketSourceBinding source, Optional<BucketCubeBinding> binding) {
        long bucketSeconds = configuration.bucketSeconds();
        if (forceOverwrite) {
            cacheBackend.evict(key);
            if (coverageIndex != null) coverageIndex.markEvicted(queryHash, bucketSeconds, bucketStart);
        }
        // Valkey is authoritative. A positive bitmap bit can outlive an eviction.
        if (!forceOverwrite && isAlreadyWarmed(key)) {
            if (coverageIndex != null) coverageIndex.markCached(queryHash, bucketSeconds, bucketStart);
            return false;
        }
        return computeAndStoreBucket(queryHash, canonicalObject, key, bucketStart, bucketEnd,
                interval, certificate, source, binding);
    }

    /**
     * Computes one complete bucket and stores it with its time-to-live. Empty results are stored too (a
     * cached empty frame is a valid "no data that day" hit); frames above the row cap are not, so a
     * near-unique GROUP BY keeps being answered by Spark instead of filling the cache tier.
     */
    private boolean computeAndStoreBucket(QueryHash queryHash, CanonicalQueryObject canonicalObject, String key,
                                          long bucketStart, long bucketEnd, CubeInterval interval, String certificate,
                                          BucketSourceBinding source, Optional<BucketCubeBinding> binding) {
        Optional<String> generation = cacheBackend.warmingGeneration();
        String bucketSql = gapQueryRewriter.buildStorageQuery(canonicalObject.physicalSql(),
                new GapPlan(Optional.empty(), List.of(), Optional.of(new TimeRange(bucketStart, bucketEnd))),
                configuration.fixedStepSeconds());
        ResultFrame frame;
        if (source == null) {
            frame = sparkExecutor.execute(bucketSql);
        } else {
            var certified = ((LatestQueryExecutorPort) sparkExecutor).executeBucket(bucketSql, source, interval, certificate);
            if (certified.isEmpty() || exactCube.certificate(source, interval).filter(certificate::equals).isEmpty()) {
                return false;
            }
            frame = certified.get();
        }
        boolean decimalComposite = !canonicalObject.metadata().compositeAliases().isEmpty()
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
        if (generation.isPresent()) {
            boolean stored = binding.isPresent()
                    ? exactCube.storeWarmBucket(key, frame, configuration.bucketTimeToLive(), generation.get(),
                        interval, binding.get(), certificate)
                    : cacheBackend.storeForGeneration(key, frame, configuration.bucketTimeToLive(), generation.get());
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

    private boolean isAlreadyWarmed(String key) {
        List<Boolean> presence = cacheBackend.existsForKeys(List.of(key));
        return !presence.isEmpty() && Boolean.TRUE.equals(presence.get(0));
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
