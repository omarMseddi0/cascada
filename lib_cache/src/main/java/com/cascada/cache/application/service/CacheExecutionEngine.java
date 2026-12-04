package com.cascada.cache.application.service;

import com.cascada.cache.application.model.config.CacheExecutionConfiguration;
import com.cascada.cache.application.model.query.BucketSourceBinding;
import com.cascada.cache.application.model.query.QueryResult;
import com.cascada.cache.application.execution.QueryCancellation;
import com.cascada.cache.application.execution.QueryExecutionScope;
import com.cascada.cache.application.port.out.BucketCachePort;
import com.cascada.cache.application.port.out.CoverageIndexPort;
import com.cascada.cache.application.port.out.GapQueryRewriterPort;
import com.cascada.cache.application.port.out.LatestQueryExecutorPort;
import com.cascada.cache.application.port.out.QueryExecutorPort;
import com.cascada.cache.application.service.cube.CubeShapeCatalog;
import com.cascada.cache.application.service.time.TimeBucketCalculator;
import com.cascada.cache.domain.model.cube.QueryShape;
import com.cascada.cache.domain.model.cube.CubeInterval;
import com.cascada.cache.domain.frame.ResultFrame;
import com.cascada.cache.domain.index.BucketCoverageBitmap;
import com.cascada.cache.domain.key.CacheKeyFactory;
import com.cascada.cache.domain.merge.AggregateFunction;
import com.cascada.cache.domain.model.query.CanonicalQueryObject;
import com.cascada.cache.domain.model.time.DailyBuckets;
import com.cascada.cache.domain.model.time.GapPlan;
import com.cascada.cache.exception.BucketEnumerationLimitExceededException;
import com.cascada.identity.domain.model.QueryHash;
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
 * <p>The three fast-path short-circuits of the reference engine are preserved exactly:
 * <ol>
 *   <li>no cacheable body buckets → run the physical SQL directly;</li>
 *   <li>zero buckets present in cache → bypass all cache machinery and run the physical SQL directly;</li>
 *   <li>partial hit → fetch cached buckets and the Spark gap in parallel, then merge.</li>
 * </ol>
 *
 * <p>Cache reads and gap queries run on the injected executor. The composition root owns its
 * capacity and lifecycle; convenience constructors use the shared JDK common pool.
 */
public final class CacheExecutionEngine {

    private final BucketCachePort cacheBackend;
    private final QueryExecutorPort sparkExecutor;
    private final GapQueryRewriterPort gapQueryRewriter;
    private final CoverageIndexPort coverageIndex;
    private final CubeShapeCatalog cubeCatalog;
    private final FrameMergeService frameMergeService;
    private final TimeBucketCalculator timeBucketCalculator;
    private final CacheExecutionConfiguration configuration;
    private final Executor executor;
    private final Clock clock;

    public CacheExecutionEngine(BucketCachePort cacheBackend, QueryExecutorPort sparkExecutor,
                                GapQueryRewriterPort gapQueryRewriter, CacheExecutionConfiguration configuration) {
        this(cacheBackend, sparkExecutor, gapQueryRewriter, configuration, null);
    }

    /**
     * With a coverage-bitmap index (plan Appendix J.1): presence is answered from one bitmap fetch
     * instead of N pipelined EXISTS commands. The index is advisory — when it has no bitmap for the
     * family the engine falls back to EXISTS, and a stale present-bit is corrected by the
     * vanished-bucket guard below, so the index can cost latency but never data.
     */
    public CacheExecutionEngine(BucketCachePort cacheBackend, QueryExecutorPort sparkExecutor,
                                GapQueryRewriterPort gapQueryRewriter, CacheExecutionConfiguration configuration,
                                CoverageIndexPort coverageIndex) {
        this(cacheBackend, sparkExecutor, gapQueryRewriter, configuration, coverageIndex, null);
    }

    /**
     * With a cube catalog (plan §8.12): full-window answers are registered by shape, and a later finer
     * query over the same window is served by verified roll-up before any bucket or Spark work. The
     * catalog is advisory — when {@code null} or when it has no verified subsumer, behaviour is
     * byte-identical to the reference engine.
     */
    public CacheExecutionEngine(BucketCachePort cacheBackend, QueryExecutorPort sparkExecutor,
                                GapQueryRewriterPort gapQueryRewriter, CacheExecutionConfiguration configuration,
                                CoverageIndexPort coverageIndex, CubeShapeCatalog cubeCatalog) {
        this(cacheBackend, sparkExecutor, gapQueryRewriter, configuration, coverageIndex, cubeCatalog,
                ForkJoinPool.commonPool());
    }

    /**
     * Accepts the executor owned by the composition root. The separate-merge-executor overload lets
     * the application give blocking retrieval and CPU aggregation different execution budgets.
     */
    public CacheExecutionEngine(BucketCachePort cacheBackend, QueryExecutorPort sparkExecutor,
                                GapQueryRewriterPort gapQueryRewriter, CacheExecutionConfiguration configuration,
                                CoverageIndexPort coverageIndex, CubeShapeCatalog cubeCatalog, Executor executor) {
        this(cacheBackend, sparkExecutor, gapQueryRewriter, configuration, coverageIndex, cubeCatalog, executor,
                Clock.systemUTC());
    }

    /** The clock decides which buckets are complete: the bucket containing "now" is live and never cached. */
    public CacheExecutionEngine(BucketCachePort cacheBackend, QueryExecutorPort sparkExecutor,
                                GapQueryRewriterPort gapQueryRewriter, CacheExecutionConfiguration configuration,
                                CoverageIndexPort coverageIndex, CubeShapeCatalog cubeCatalog, Executor executor,
                                Clock clock) {
        this(cacheBackend, sparkExecutor, gapQueryRewriter, configuration, coverageIndex, cubeCatalog,
                executor, clock, executor);
    }

    /** Separate blocking retrieval from the composition root's shared CPU merge budget. */
    public CacheExecutionEngine(BucketCachePort cacheBackend, QueryExecutorPort sparkExecutor,
                                GapQueryRewriterPort gapQueryRewriter, CacheExecutionConfiguration configuration,
                                CoverageIndexPort coverageIndex, CubeShapeCatalog cubeCatalog, Executor executor,
                                Clock clock, Executor mergeExecutor) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.cacheBackend = Objects.requireNonNull(cacheBackend, "cacheBackend");
        this.sparkExecutor = Objects.requireNonNull(sparkExecutor, "sparkExecutor");
        this.gapQueryRewriter = Objects.requireNonNull(gapQueryRewriter, "gapQueryRewriter");
        this.coverageIndex = coverageIndex;
        this.cubeCatalog = cubeCatalog;
        this.configuration = Objects.requireNonNull(configuration, "configuration");
        this.executor = Objects.requireNonNull(executor, "executor");
        this.timeBucketCalculator = new TimeBucketCalculator(configuration.bucketSeconds());
        this.frameMergeService = new FrameMergeService(configuration.fixedStepSeconds(),
                configuration.timeColumnName(), configuration.mergeWorkerCount(),
                Objects.requireNonNull(mergeExecutor, "mergeExecutor"));
    }

    /** Read only this query hash, and only if its buckets cover the entire requested window. */
    public Optional<ResultFrame> tryReadComplete(CanonicalQueryObject query, QueryHash queryHash) {
        return tryReadComplete(query, queryHash, null);
    }

    public Optional<ResultFrame> tryReadComplete(CanonicalQueryObject query, QueryHash queryHash,
                                                  BucketSourceBinding source) {
        requireActive();
        try {
            var range = query.timeRange();
            var buckets = timeBucketCalculator.getCompletedBuckets(range.startTimestampSeconds(),
                    range.endTimestampSeconds(), clock.instant().getEpochSecond());
            if (buckets.body().isEmpty() || buckets.head().isPresent() || buckets.tail().isPresent()) {
                return Optional.empty();
            }
            var certificates = certificates(source, buckets.body());
            List<String> keys = bucketKeys(queryHash, buckets.body(), source, certificates);
            if (keys.isEmpty()) return Optional.empty();
            // Positive bitmap hits still go through the ordinary reader, which detects vanished
            // buckets. A partial bitmap cannot rule out buckets warmed by another process.
            boolean allKnown = source == null
                    && knownPresence(queryHash, buckets.body()).filter(CacheExecutionEngine::allPresent).isPresent();
            if (!allKnown && !allPresent(backendPresence(keys))) return Optional.empty();

            var merge = frameMergeService.incremental(query);
            var vanished = new ArrayList<Long>();
            readCachedFrames(keys, buckets.body(), merge, vanished);
            if (!vanished.isEmpty()) return Optional.empty();
            var frame = merge.finish();
            return certificates.equals(certificates(source, buckets.body())) ? Optional.of(frame) : Optional.empty();
        } catch (RuntimeException unavailable) {
            propagateCancellation(unavailable);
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
                if (certificate == null) return List.of();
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
        requireActive();
        String revision = source == null ? readCubeRevision(canonicalObject) : null;
        QueryShape queryShape = revision == null ? null : CubeShapeCatalog.shapeOf(canonicalObject);
        if (revision != null) {
            Optional<ResultFrame> cubeAnswer = findCurrentCubeAnswer(canonicalObject, queryShape, revision);
            if (cubeAnswer.isPresent()) {
                return permitsReuse.getAsBoolean() ? new QueryResult(cubeAnswer.get(), true)
                        : executeAuthoritatively(canonicalObject, null, null);
            }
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
            return executeAuthoritatively(canonicalObject, queryShape, revision);
        }
        List<Long> completedBucketStarts = buckets.body();

        if (completedBucketStarts.isEmpty()) {
            return executeAuthoritatively(canonicalObject, queryShape, revision);
        }

        Map<CubeInterval, String> certificates;
        List<String> requiredKeys;
        List<Boolean> presenceMask;
        try {
            certificates = certificates(source, completedBucketStarts);
            requiredKeys = bucketKeys(queryHash, completedBucketStarts, source, certificates);
            presenceMask = requiredKeys.isEmpty() ? List.of() : source == null
                    ? resolvePresence(queryHash, completedBucketStarts, requiredKeys) : backendPresence(requiredKeys);
        } catch (RuntimeException cacheFailure) {
            propagateCancellation(cacheFailure);
            return executeAuthoritatively(canonicalObject, queryShape, revision);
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

        // Fast path 2: zero cache hits -> bypass all cache machinery. The read path never writes; the
        // warmer is the only writer, so a miss is answered and voted for warming, never stored here.
        if (cachedKeys.isEmpty()) {
            return executeAuthoritatively(canonicalObject, queryShape, revision);
        }
        if (!permitsReuse.getAsBoolean()) return executeAuthoritatively(canonicalObject, null, null);

        GapPlan gapPlan = new GapPlan(buckets.head(), missingBucketStarts, buckets.tail());
        IncrementalFrameMerge merge = frameMergeService.incremental(canonicalObject);
        List<Long> vanishedBucketStarts = new ArrayList<>();
        CompletableFuture<Void> cacheFuture = CompletableFuture.runAsync(
                QueryExecutionScope.propagate(() -> readCachedFrames(
                        cachedKeys, cachedBucketStarts, merge, vanishedBucketStarts)), executor);

        CompletableFuture<ResultFrame> gapFuture = gapPlan.hasGaps()
                ? CompletableFuture.supplyAsync(
                        QueryExecutionScope.propagate(() -> executeSql(gapQueryRewriter.buildGapQuery(
                                canonicalObject.physicalSql(), gapPlan))), executor)
                : CompletableFuture.completedFuture(ResultFrame.empty());

        try {
            cacheFuture.join();
        } catch (RuntimeException cacheFailure) {
            propagateCancellation(cacheFailure);
            // Prevent a queued gap task from starting after the authoritative fallback begins.
            // A running query is left untouched because the executor port has no cancellation contract.
            gapFuture.cancel(false);
            return executeAuthoritatively(canonicalObject, queryShape, revision);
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
            return new QueryResult(catalogFullWindowAnswer(canonicalObject, queryShape,
                    answer, revision, cachedKeys), vanishedBucketStarts.size() < cachedKeys.size());
        } catch (RuntimeException cacheOrMergeFailure) {
            propagateCancellation(cacheOrMergeFailure);
            // A decoded but corrupt/incompatible cache frame must not make the query unavailable.
            // The full physical query is authoritative and avoids trusting any cache-derived data.
            return executeAuthoritatively(canonicalObject, queryShape, revision);
        }
    }

    private CubeInterval interval(long start) {
        return new CubeInterval(start, Math.addExact(start, configuration.bucketSeconds()));
    }

    private Map<CubeInterval, String> certificates(BucketSourceBinding binding, List<Long> starts) {
        if (binding == null) return Map.of();
        return ((LatestQueryExecutorPort) sparkExecutor).certifyBuckets(binding.source(), binding.timeColumn(),
                starts.stream().map(this::interval).toList());
    }

    private String readCubeRevision(CanonicalQueryObject query) {
        // Whole-window roll-up can't safely reuse time series, derived measures, or truncated output.
        boolean cubeShapeEligible = cubeCatalog != null
                && !query.metadata().isTimeSeries()
                && !query.postProcessing().hasLimit()
                && !query.postProcessing().hasOrderBy()
                && !hasDerivedMeasures(query)
                && query.metadata().compositeAliases().isEmpty();
        if (!cubeShapeEligible) {
            return null;
        }
        try {
            return cacheBackend.revision().orElse(null);
        } catch (RuntimeException unavailable) {
            propagateCancellation(unavailable);
            return null;
        }
    }

    private Optional<ResultFrame> findCurrentCubeAnswer(CanonicalQueryObject query, QueryShape shape, String revision) {
        try {
            Optional<ResultFrame> answer = cubeCatalog.tryAnswer(query.timeRange(), shape, revision);
            if (answer.isPresent() && cacheBackend.revision().filter(revision::equals).isPresent()) {
                return answer;
            }
        } catch (RuntimeException unavailable) {
            propagateCancellation(unavailable);
        }
        return Optional.empty();
    }

    private void readCachedFrames(List<String> cachedKeys, List<Long> cachedBucketStarts,
                                  IncrementalFrameMerge merge, List<Long> vanishedBucketStarts) {
        int[] delivered = {0};
        cacheBackend.visitKeys(cachedKeys, (index, frame) -> {
            if (index == null || index != delivered[0] || index >= cachedKeys.size() || frame == null) {
                throw new IllegalStateException("cache returned an invalid frame index or null frame entry");
            }
            delivered[0]++;
            if (frame.isPresent()) {
                merge.add(frame.get());
            } else {
                vanishedBucketStarts.add(cachedBucketStarts.get(index));
            }
        });
        if (delivered[0] != cachedKeys.size()) {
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

    /** A complete full-window answer becomes a cube candidate for finer queries over the same window. */
    private ResultFrame catalogFullWindowAnswer(CanonicalQueryObject canonicalObject,
                                                QueryShape queryShape, ResultFrame answer, String revision, List<String> dependencies) {
        if (revision != null && isCompletedWindow(canonicalObject)) {
            try {
                Optional<java.time.Duration> ttl = dependencies.isEmpty() ? Optional.empty()
                        : cacheBackend.remainingTimeToLive(dependencies);
                if (!dependencies.isEmpty() && ttl.isEmpty()) return answer;
                if (cacheBackend.revision().filter(revision::equals).isPresent()) {
                    cubeCatalog.register(canonicalObject.timeRange(), queryShape, answer, revision, ttl);
                }
            } catch (RuntimeException ignored) {
                propagateCancellation(ignored);
                // The cube is an optional accelerator; a catalog failure cannot invalidate a query result.
            }
        }
        return answer;
    }

    /**
     * Phase-1 presence: one coverage-bitmap fetch when the index knows this family (Appendix J.1),
     * otherwise the reference pipelined-EXISTS path. The bitmap is advisory; the vanished-bucket
     * guard in {@link #execute} corrects any stale present-bit, so this can never lose data.
     */
    private List<Boolean> resolvePresence(QueryHash queryHash, List<Long> bodyDays, List<String> requiredKeys) {
        return knownPresence(queryHash, bodyDays).orElseGet(() -> backendPresence(requiredKeys));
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
            } catch (RuntimeException ignored) {
                propagateCancellation(ignored);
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

    private QueryResult executeAuthoritatively(CanonicalQueryObject canonicalObject,
                                               QueryShape queryShape, String revision) {
        return new QueryResult(catalogFullWindowAnswer(canonicalObject, queryShape,
                executeSql(canonicalObject.originalPhysicalSql()), revision, List.of()), false);
    }

    /** A window touching the live bucket would freeze in-progress data, so only finished windows are catalogued. */
    private boolean isCompletedWindow(CanonicalQueryObject canonicalObject) {
        return canonicalObject.timeRange().endTimestampSeconds()
                < timeBucketCalculator.currentBucketStart(clock.instant().getEpochSecond());
    }

    /** AVG is fetched as SUM and COUNT ingredients and divided by the merge. */
    private static boolean hasDerivedMeasures(CanonicalQueryObject canonicalObject) {
        return canonicalObject.metadata().measureAggregates().containsValue(AggregateFunction.AVERAGE);
    }

    private ResultFrame executeSql(String sql) {
        requireActive();
        return sparkExecutor.execute(sql);
    }

    private static void requireActive() {
        QueryCancellation.requireCurrentActive();
    }

    private static void propagateCancellation(RuntimeException failure) {
        QueryCancellation.rethrowIfCancelled(failure);
    }

}
