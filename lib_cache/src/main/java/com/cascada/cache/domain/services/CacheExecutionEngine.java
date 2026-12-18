package com.cascada.cache.domain.services;

import com.cascada.cache.domain.exceptions.BucketEnumerationLimitExceededException;
import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.models.cancellation.QueryExecutionScope;
import com.cascada.cache.domain.models.config.CacheExecutionConfiguration;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeWindowObservation;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.index.BucketCoverageBitmap;
import com.cascada.cache.domain.models.key.CacheKeyFactory;
import com.cascada.cache.domain.models.query.BucketSourceBinding;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.query.QueryResult;
import com.cascada.cache.domain.models.time.DailyBuckets;
import com.cascada.cache.domain.models.time.GapPlan;
import com.cascada.cache.domain.ports.out.BucketCachePort;
import com.cascada.cache.domain.ports.out.CoverageIndexPort;
import com.cascada.cache.domain.ports.out.GapQueryRewriterPort;
import com.cascada.cache.domain.ports.out.LatestQueryExecutorPort;
import com.cascada.cache.domain.ports.out.QueryExecutorPort;
import com.cascada.cache.domain.services.cube.CubeShapeCatalog;
import com.cascada.cache.domain.services.time.TimeBucketCalculator;
import com.cascada.identity.domain.models.QueryHash;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.function.BooleanSupplier;

/**
 * Answers queries using verified cube results, cached buckets, and Spark for missing ranges.
 *
 * <p>Cache reads and gap queries run on the injected executor. The composition root owns its
 * capacity and lifecycle; convenience constructors use the shared JDK common pool.
 */
public final class CacheExecutionEngine {

    private final BucketCachePort cacheBackend;
    private final QueryExecutorPort queryExecutor;
    private final GapQueryRewriterPort gapQueryRewriter;
    private final CoverageIndexPort coverageIndex;
    private final WholeWindowCubeReuse wholeWindowCubes;
    private final FrameMergeService frameMergeService;
    private final TimeBucketCalculator timeBucketCalculator;
    private final CacheExecutionConfiguration configuration;
    private final Executor executor;
    private final Clock clock;

    public CacheExecutionEngine(BucketCachePort cacheBackend, QueryExecutorPort queryExecutor,
                                GapQueryRewriterPort gapQueryRewriter, CacheExecutionConfiguration configuration) {
        this(cacheBackend, queryExecutor, gapQueryRewriter, configuration, null);
    }

    /**
     * With a coverage-bitmap index (plan Appendix J.1): presence is answered from one bitmap fetch
     * instead of N pipelined EXISTS commands. The index is advisory — when it has no bitmap for the
     * family the engine falls back to EXISTS, and a stale present-bit is corrected by the
     * vanished-bucket guard below, so the index can cost latency but never data.
     */
    public CacheExecutionEngine(BucketCachePort cacheBackend, QueryExecutorPort queryExecutor,
                                GapQueryRewriterPort gapQueryRewriter, CacheExecutionConfiguration configuration,
                                CoverageIndexPort coverageIndex) {
        this(cacheBackend, queryExecutor, gapQueryRewriter, configuration, coverageIndex, null);
    }

    /**
     * With a cube catalog (plan §8.12): full-window answers are registered by shape, and a later finer
     * query over the same window is served by verified roll-up before any bucket or Spark work. The
     * catalog is advisory — when {@code null} or when it has no verified subsumer, behaviour is
     * byte-identical to the reference engine.
     */
    public CacheExecutionEngine(BucketCachePort cacheBackend, QueryExecutorPort queryExecutor,
                                GapQueryRewriterPort gapQueryRewriter, CacheExecutionConfiguration configuration,
                                CoverageIndexPort coverageIndex, CubeShapeCatalog cubeCatalog) {
        this(cacheBackend, queryExecutor, gapQueryRewriter, configuration, coverageIndex, cubeCatalog,
                ForkJoinPool.commonPool());
    }

    /**
     * Accepts the executor owned by the composition root. The separate-merge-executor overload lets
     * the application give blocking retrieval and CPU aggregation different execution budgets.
     */
    public CacheExecutionEngine(BucketCachePort cacheBackend, QueryExecutorPort queryExecutor,
                                GapQueryRewriterPort gapQueryRewriter, CacheExecutionConfiguration configuration,
                                CoverageIndexPort coverageIndex, CubeShapeCatalog cubeCatalog, Executor executor) {
        this(cacheBackend, queryExecutor, gapQueryRewriter, configuration, coverageIndex, cubeCatalog, executor,
                Clock.systemUTC());
    }

    /** The clock decides which buckets are complete: the bucket containing "now" is live and never cached. */
    public CacheExecutionEngine(BucketCachePort cacheBackend, QueryExecutorPort queryExecutor,
                                GapQueryRewriterPort gapQueryRewriter, CacheExecutionConfiguration configuration,
                                CoverageIndexPort coverageIndex, CubeShapeCatalog cubeCatalog, Executor executor,
                                Clock clock) {
        this(cacheBackend, queryExecutor, gapQueryRewriter, configuration, coverageIndex, cubeCatalog,
                executor, clock, executor);
    }

    /** Separate blocking retrieval from the composition root's shared CPU merge budget. */
    public CacheExecutionEngine(BucketCachePort cacheBackend, QueryExecutorPort queryExecutor,
                                GapQueryRewriterPort gapQueryRewriter, CacheExecutionConfiguration configuration,
                                CoverageIndexPort coverageIndex, CubeShapeCatalog cubeCatalog, Executor executor,
                                Clock clock, Executor mergeExecutor) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.cacheBackend = Objects.requireNonNull(cacheBackend, "cacheBackend");
        this.queryExecutor = Objects.requireNonNull(queryExecutor, "queryExecutor");
        this.gapQueryRewriter = Objects.requireNonNull(gapQueryRewriter, "gapQueryRewriter");
        this.coverageIndex = coverageIndex;
        this.configuration = Objects.requireNonNull(configuration, "configuration");
        this.executor = Objects.requireNonNull(executor, "executor");
        this.timeBucketCalculator = new TimeBucketCalculator(configuration.bucketSeconds());
        this.wholeWindowCubes = new WholeWindowCubeReuse(cacheBackend, cubeCatalog, timeBucketCalculator, clock);
        this.frameMergeService = new FrameMergeService(configuration.fixedStepSeconds(),
                configuration.timeColumnName(), configuration.mergeWorkerCount(),
                Objects.requireNonNull(mergeExecutor, "mergeExecutor"),
                query -> queryExecutor.compositeArithmetic(gapQueryRewriter.buildGapQuery(query.physicalSql(),
                        new GapPlan(Optional.of(query.timeRange()), List.of(), Optional.empty()))));
    }

    /** Read only this query hash, and only if its buckets cover the entire requested window. */
    public Optional<ResultFrame> tryReadComplete(CanonicalQueryObject query, QueryHash queryHash) {
        return tryReadComplete(query, queryHash, null);
    }

    public Optional<ResultFrame> tryReadComplete(CanonicalQueryObject query, QueryHash queryHash,
                                                 BucketSourceBinding source) {
        QueryCancellation.requireCurrentActive();
        try {
            var range = query.timeRange();
            var buckets = timeBucketCalculator.getCompletedBuckets(range.startTimestampSeconds(),
                    range.endTimestampSeconds(), clock.instant().getEpochSecond());
            if (buckets.body().isEmpty() || buckets.head().isPresent() || buckets.tail().isPresent()) {
                return Optional.empty();
            }
            var certificates = certificates(source, buckets.body());
            List<String> keys = bucketKeys(queryHash, buckets.body(), source, certificates);
            if (keys.isEmpty()) {
                return Optional.empty();
            }
            // Positive bitmap hits still go through the ordinary reader, which detects vanished
            // buckets. A partial bitmap cannot rule out buckets warmed by another process.
            boolean allKnown = source == null
                    && knownPresence(queryHash, buckets.body()).filter(CacheExecutionEngine::allPresent).isPresent();
            if (!allKnown && !allPresent(backendPresence(keys))) {
                return Optional.empty();
            }

            var merge = frameMergeService.incremental(query);
            var vanishedBucketStarts = new ArrayList<Long>();
            readCachedFrames(keys, buckets.body(), merge, vanishedBucketStarts, keys.size() == 1);
            if (!vanishedBucketStarts.isEmpty()) {
                return Optional.empty();
            }
            var frame = merge.finish();
            return certificates.equals(certificates(source, buckets.body())) ? Optional.of(frame) : Optional.empty();
        } catch (RuntimeException unavailable) {
            QueryCancellation.rethrowIfCancelled(unavailable);
            return Optional.empty();
        }
    }

    private static boolean allPresent(List<Boolean> mask) {
        return mask.stream().allMatch(Boolean.TRUE::equals);
    }

    private List<String> bucketKeys(QueryHash queryHash, List<Long> starts, BucketSourceBinding source,
                                      Map<CubeInterval, String> certificates) {
        var keys = new ArrayList<String>(starts.size());
        for (long bucketStart : starts) {
            if (source == null) {
                keys.add(CacheKeyFactory.buildBucketKey(queryHash, bucketStart, configuration.bucketSeconds()));
            } else {
                String certificate = certificates.get(interval(bucketStart));
                if (certificate == null) {
                    return List.of();
                }
                keys.add(CacheKeyFactory.buildCertifiedBucketKey(queryHash, bucketStart,
                        configuration.bucketSeconds(), certificate));
            }
        }
        return keys;
    }

    public ResultFrame execute(CanonicalQueryObject canonicalObject, QueryHash queryHash) {
        return executeResult(canonicalObject, queryHash, null).frame();
    }

    public QueryResult executeResult(CanonicalQueryObject canonicalObject, QueryHash queryHash,
                                     BucketSourceBinding source) {
        return executeResult(canonicalObject, queryHash, source, () -> true);
    }

    QueryResult executeResult(CanonicalQueryObject canonicalObject, QueryHash queryHash,
                              BucketSourceBinding source, BooleanSupplier permitsReuse) {
        QueryCancellation.requireCurrentActive();
        Optional<CubeWindowObservation> cubeObservation = source == null
                ? wholeWindowCubes.observe(canonicalObject) : Optional.empty();
        Optional<ResultFrame> cubeAnswer = cubeObservation.flatMap(wholeWindowCubes::findAnswer);
        if (cubeAnswer.isPresent()) {
            return permitsReuse.getAsBoolean() ? new QueryResult(cubeAnswer.orElseThrow(), true)
                    : executeAuthoritatively(canonicalObject, Optional.empty());
        }

        long startTimestamp = canonicalObject.timeRange().startTimestampSeconds();
        long endTimestamp = canonicalObject.timeRange().endTimestampSeconds();

        DailyBuckets buckets;
        try {
            buckets = timeBucketCalculator.getCompletedBuckets(startTimestamp, endTimestamp,
                    clock.instant().getEpochSecond());
        } catch (BucketEnumerationLimitExceededException excessiveWindow) {
            // A large query is still valid SQL; bypass the cache plan before any bucket list or keys
            // are allocated and let the authoritative executor handle the requested window.
            return executeAuthoritatively(canonicalObject, cubeObservation);
        }
        List<Long> completedBucketStarts = buckets.body();

        if (completedBucketStarts.isEmpty()) {
            return executeAuthoritatively(canonicalObject, cubeObservation);
        }

        Map<CubeInterval, String> certificates;
        List<String> requiredKeys;
        List<Boolean> presenceMask;
        try {
            certificates = certificates(source, completedBucketStarts);
            requiredKeys = bucketKeys(queryHash, completedBucketStarts, source, certificates);
            if (requiredKeys.isEmpty()) {
                presenceMask = List.of();
            } else if (source == null) {
                presenceMask = resolvePresence(queryHash, completedBucketStarts, requiredKeys);
            } else {
                presenceMask = backendPresence(requiredKeys);
            }
        } catch (RuntimeException cacheFailure) {
            QueryCancellation.rethrowIfCancelled(cacheFailure);
            return executeAuthoritatively(canonicalObject, cubeObservation);
        }
        List<String> cachedKeys = new ArrayList<>();
        List<Long> cachedBucketStarts = new ArrayList<>();
        List<Long> missingBucketStarts = new ArrayList<>();
        for (int index = 0; index < requiredKeys.size(); index++) {
            if (Boolean.TRUE.equals(presenceMask.get(index))) {
                cachedKeys.add(requiredKeys.get(index));
                cachedBucketStarts.add(completedBucketStarts.get(index));
            } else {
                missingBucketStarts.add(completedBucketStarts.get(index));
            }
        }

        // Warming owns cache writes. A query with no hits can run directly.
        if (cachedKeys.isEmpty()) {
            return executeAuthoritatively(canonicalObject, cubeObservation);
        }
        if (!permitsReuse.getAsBoolean()) {
            return executeAuthoritatively(canonicalObject, Optional.empty());
        }

        GapPlan gapPlan = new GapPlan(buckets.head(), missingBucketStarts, buckets.tail());
        IncrementalFrameMerge merge = frameMergeService.incremental(canonicalObject);
        List<Long> vanishedBucketStarts = new ArrayList<>();
        CompletableFuture<Void> cacheFuture = CompletableFuture.runAsync(
                QueryExecutionScope.propagate(() -> readCachedFrames(
                        cachedKeys, cachedBucketStarts, merge, vanishedBucketStarts,
                        cachedKeys.size() == 1 && !gapPlan.hasGaps())), executor);

        CompletableFuture<ResultFrame> gapFuture = gapPlan.hasGaps()
                ? CompletableFuture.supplyAsync(
                        QueryExecutionScope.propagate(() -> executeSql(gapQueryRewriter.buildGapQuery(
                                canonicalObject.physicalSql(), gapPlan))), executor)
                : CompletableFuture.completedFuture(ResultFrame.empty());

        try {
            cacheFuture.join();
        } catch (RuntimeException cacheFailure) {
            QueryCancellation.rethrowIfCancelled(cacheFailure);
            // Prevent a queued gap task from starting after the authoritative fallback begins.
            // A running query is left untouched because the executor port has no cancellation contract.
            gapFuture.cancel(false);
            return executeAuthoritatively(canonicalObject, cubeObservation);
        }

        // Expired or evicted buckets are absent from the original gap plan. Start their recovery
        // before joining the original gap so both Spark queries can overlap.
        CompletableFuture<ResultFrame> recoveryFuture = recoverVanishedBuckets(canonicalObject, vanishedBucketStarts);

        ResultFrame gapFrame = gapFuture.join();
        if (gapPlan.hasGaps()) {
            merge.add(gapFrame);
        }

        ResultFrame recoveredFrame = recoveryFuture.join();
        if (!vanishedBucketStarts.isEmpty()) {
            merge.add(recoveredFrame);
        }

        try {
            var answer = merge.finish();
            if (source != null) {
                var current = certificates(source, cachedBucketStarts);
                for (var entry : current.entrySet()) {
                    if (!entry.getValue().equals(certificates.get(entry.getKey()))) {
                        throw new IllegalStateException("cached source population changed");
                    }
                }
                if (current.size() != cachedBucketStarts.size()) {
                    throw new IllegalStateException("cached source population is unavailable");
                }
            }
            cubeObservation.ifPresent(observed -> wholeWindowCubes.rememberAnswer(observed, answer, cachedKeys));
            return new QueryResult(answer, vanishedBucketStarts.size() < cachedKeys.size());
        } catch (RuntimeException cacheOrMergeFailure) {
            QueryCancellation.rethrowIfCancelled(cacheOrMergeFailure);
            // A decoded but corrupt/incompatible cache frame must not make the query unavailable.
            // The full physical query is authoritative and avoids trusting any cache-derived data.
            return executeAuthoritatively(canonicalObject, cubeObservation);
        }
    }

    private CubeInterval interval(long start) {
        return new CubeInterval(start, Math.addExact(start, configuration.bucketSeconds()));
    }

    private Map<CubeInterval, String> certificates(BucketSourceBinding binding, List<Long> starts) {
        if (binding == null) {
            return Map.of();
        }
        return ((LatestQueryExecutorPort) queryExecutor).certifyBuckets(binding.source(), binding.timeColumn(),
                starts.stream().map(this::interval).toList());
    }

    private void readCachedFrames(List<String> cachedKeys, List<Long> cachedBucketStarts,
                                  IncrementalFrameMerge merge, List<Long> vanishedBucketStarts, boolean completeBucket) {
        int[] deliveredFrames = {0};
        cacheBackend.visitKeys(cachedKeys, (index, frame) -> {
            if (index == null || index != deliveredFrames[0] || index >= cachedKeys.size() || frame == null) {
                throw new IllegalStateException("cache returned an invalid frame index or null frame entry");
            }
            deliveredFrames[0]++;
            if (frame.isPresent()) {
                merge.addCached(frame.get(), completeBucket);
            } else {
                vanishedBucketStarts.add(cachedBucketStarts.get(index));
            }
        });
        if (deliveredFrames[0] != cachedKeys.size()) {
            throw new IllegalStateException("cache returned an invalid number of frames");
        }
    }

    private CompletableFuture<ResultFrame> recoverVanishedBuckets(CanonicalQueryObject query,
                                                                  List<Long> vanishedBucketStarts) {
        if (vanishedBucketStarts.isEmpty()) {
            return CompletableFuture.completedFuture(ResultFrame.empty());
        }
        return CompletableFuture.supplyAsync(
                QueryExecutionScope.propagate(() -> executeSql(gapQueryRewriter.buildGapQuery(
                        query.physicalSql(), new GapPlan(Optional.empty(), vanishedBucketStarts, Optional.empty())))),
                executor);
    }

    /**
     * A coverage bitmap avoids pipelined EXISTS calls for a known query family.
     * The cache read detects stale positive bits so the affected buckets can be recovered.
     */
    private List<Boolean> resolvePresence(QueryHash queryHash, List<Long> bodyDays, List<String> requiredKeys) {
        var known = knownPresence(queryHash, bodyDays);
        if (known.isEmpty()) return backendPresence(requiredKeys);
        var mask = known.orElseThrow();
        if (allPresent(mask)) return mask;

        // A local negative is unknown to this process. Another warmer may own the key.
        var unknown = new ArrayList<String>();
        for (int i = 0; i < mask.size(); i++) {
            if (!mask.get(i)) unknown.add(requiredKeys.get(i));
        }
        var confirmed = backendPresence(unknown).iterator();
        var resolved = new ArrayList<>(mask);
        for (int i = 0; i < mask.size(); i++) {
            if (!mask.get(i)) resolved.set(i, confirmed.next());
        }
        return resolved;
    }

    private Optional<List<Boolean>> knownPresence(QueryHash queryHash, List<Long> bodyDays) {
        if (coverageIndex != null) {
            try {
                Optional<BucketCoverageBitmap> bitmap = coverageIndex.load(queryHash, configuration.bucketSeconds());
                if (bitmap.isPresent()) {
                    List<Boolean> mask = bitmap.get().presenceMask(bodyDays);
                    if (mask != null && mask.size() == bodyDays.size()
                            && mask.stream().noneMatch(Objects::isNull)) {
                        return Optional.of(mask);
                    }
                }
            } catch (RuntimeException indexFailure) {
                QueryCancellation.rethrowIfCancelled(indexFailure);
                // The index is advisory. A failed/corrupt index falls through to backend EXISTS.
            }
        }
        return Optional.empty();
    }

    private List<Boolean> backendPresence(List<String> requiredKeys) {
        List<Boolean> mask = cacheBackend.existsForKeys(requiredKeys);
        if (mask == null || mask.size() != requiredKeys.size() || mask.stream().anyMatch(Objects::isNull)) {
            throw new IllegalStateException("cache returned an invalid presence mask");
        }
        return mask;
    }

    private QueryResult executeAuthoritatively(CanonicalQueryObject query,
                                               Optional<CubeWindowObservation> cubeObservation) {
        ResultFrame answer = executeSql(query.originalPhysicalSql());
        cubeObservation.ifPresent(observed -> wholeWindowCubes.rememberAnswer(observed, answer, List.of()));
        return new QueryResult(answer, false);
    }

    private ResultFrame executeSql(String sql) {
        QueryCancellation.requireCurrentActive();
        return queryExecutor.execute(sql);
    }
}
