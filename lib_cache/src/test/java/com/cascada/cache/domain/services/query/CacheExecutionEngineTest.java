package com.cascada.cache.domain.services.query;

import com.cascada.cache.domain.services.merge.FrameMergeService;
import com.cascada.cache.infra.cache.ValkeyCacheBackendAdapter;
import com.cascada.cache.infra.serialization.PortableFrameSerializer;
import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.models.cancellation.QueryExecutionScope;
import com.cascada.cache.domain.models.config.CacheExecutionConfiguration;
import com.cascada.cache.domain.ports.out.BucketCachePort;
import com.cascada.cache.domain.ports.out.CacheBackendPort;
import com.cascada.cache.domain.ports.out.GapQueryRewriterPort;
import com.cascada.cache.domain.ports.out.QueryExecutorPort;
import com.cascada.cache.domain.services.hashing.QueryHashGenerator;
import com.cascada.cache.domain.services.time.TimeBucketCalculator;
import com.cascada.cache.domain.models.admin.CacheScope;
import com.cascada.cache.domain.models.frame.ColumnType;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.key.CacheKeyFactory;
import com.cascada.cache.domain.models.merge.AggregateFunction;
import com.cascada.cache.domain.models.admin.CacheSizeReport;
import com.cascada.cache.domain.models.hashing.HashComponents;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.query.PostProcessing;
import com.cascada.cache.domain.models.query.QueryMetadata;
import com.cascada.cache.domain.models.time.GapPlan;
import com.cascada.cache.domain.models.time.TimeRange;
import com.cascada.cache.fixture.ValkeyTestDatabase;
import com.cascada.identity.domain.models.QueryHash;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static com.cascada.cache.domain.services.query.EngineTestFixtures.appFrame;
import static com.cascada.cache.domain.services.query.EngineTestFixtures.globalAggregateOverThreeDays;

/**
 * End-to-end exercise of the runnable engine with an in-memory backend and a fake Spark executor:
 * partial-hit merge, and the two direct-to-Spark fast paths.
 */
@EnabledIfEnvironmentVariable(named = ValkeyTestDatabase.ENVIRONMENT_VARIABLE, matches = ".+")
class CacheExecutionEngineTest {

    @RegisterExtension
    final ValkeyTestDatabase valkey = new ValkeyTestDatabase();

    @Test
    void cancellationDuringCachePresenceCannotLaunchAnAuthoritativeFallback() {
        var cancellation = new QueryCancellation();
        AtomicInteger sparkCalls = new AtomicInteger();
        BucketCachePort backend = new BucketCachePort() {
            @Override public List<Boolean> existsForKeys(List<String> keys) {
                cancellation.cancel();
                throw new java.util.concurrent.CancellationException("request cancelled during cache read");
            }
            @Override public List<Optional<ResultFrame>> multiGet(List<String> keys) { throw new AssertionError(); }
            @Override public void store(String key, ResultFrame frame, Duration timeToLive) { throw new AssertionError(); }
            @Override public void evict(String key) { }
        };
        var engine = new CacheExecutionEngine(backend, sql -> {
            sparkCalls.incrementAndGet();
            return ResultFrame.empty();
        }, (sql, gap) -> "GAP", CacheExecutionConfiguration.defaults());
        try (var scope = new QueryExecutionScope(cancellation)) {
            assertThatThrownBy(() -> engine.execute(globalAggregateOverThreeDays(),
                    hashGenerator.generateQueryHash(globalAggregateOverThreeDays())))
                    .isInstanceOf(java.util.concurrent.CancellationException.class);
        }
        assertThat(sparkCalls).hasValue(0);
    }

    @Test
    void orderedStreamingVisitsAvoidBulkRetentionAndMalformedVisitsFallBack() {
        CanonicalQueryObject canonical = globalAggregateOverThreeDays();
        QueryHash hash = hashGenerator.generateQueryHash(canonical, 300);
        for (boolean malformed : List.of(false, true)) {
            com.cascada.cache.domain.ports.out.BucketCachePort backend = new com.cascada.cache.domain.ports.out.BucketCachePort() {
                @Override public List<Boolean> existsForKeys(List<String> keys) { return keys.stream().map(key -> true).toList(); }
                @Override public List<Optional<ResultFrame>> multiGet(List<String> keys) {
                    throw new AssertionError("query should consume streamed frames rather than a bulk decoded list");
                }
                @Override public void visitKeys(List<String> keys,
                        java.util.function.BiConsumer<Integer, Optional<ResultFrame>> visitor) {
                    for (int index = 0; index < (malformed ? 1 : keys.size()); index++) {
                        visitor.accept(index, Optional.of(appFrame("netflix", 10.0)));
                    }
                }
                @Override public void store(String key, ResultFrame frame, Duration timeToLive) { }
            @Override public void evict(String key) { }
            };
            AtomicInteger calls = new AtomicInteger();
            QueryExecutorPort spark = sql -> { calls.incrementAndGet(); assertThat(sql).isEqualTo("FULL_SQL"); return appFrame("netflix", 123.0); };
            ResultFrame answer = new CacheExecutionEngine(backend, spark, (sql, plan) -> "GAP_SQL",
                    CacheExecutionConfiguration.defaults()).execute(canonical, hash);
            assertThat(answer.rows().get(0).get("bytes")).isEqualTo(malformed ? 123.0 : 30.0);
            assertThat(calls.get()).isEqualTo(malformed ? 1 : 0);
        }
    }

    @Test
    void streamedRetrievalAndCpuMergingUseIndependentExecutors() throws Exception {
        CanonicalQueryObject canonical = globalAggregateOverThreeDays();
        QueryHash hash = hashGenerator.generateQueryHash(canonical, 300);
        var cpuSubmissions = new AtomicInteger();
        BucketCachePort backend = new BucketCachePort() {
            @Override public List<Boolean> existsForKeys(List<String> keys) { return keys.stream().map(key -> true).toList(); }
            @Override public List<Optional<ResultFrame>> multiGet(List<String> keys) { throw new AssertionError("stream required"); }
            @Override public void visitKeys(List<String> keys, java.util.function.BiConsumer<Integer,Optional<ResultFrame>> visitor) {
                assertThat(Thread.currentThread().getName()).startsWith("cache-io-test");
                for (int index = 0; index < keys.size(); index++) visitor.accept(index, Optional.of(appFrame("netflix", 10)));
            }
            @Override public void store(String key, ResultFrame frame, Duration ttl) { }
            @Override public void evict(String key) { }
        };
        var io = java.util.concurrent.Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon().name("cache-io-test").factory());
        var cpu = java.util.concurrent.Executors.newFixedThreadPool(2, Thread.ofPlatform().daemon().name("cache-cpu-test").factory());
        var request = java.util.concurrent.Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon().factory());
        try {
            java.util.concurrent.Executor countedCpu = work -> { cpuSubmissions.incrementAndGet(); cpu.execute(work); };
            var engine = new CacheExecutionEngine(backend, sql -> { throw new AssertionError("unexpected fallback"); },
                    (sql, gap) -> "GAP_SQL", new CacheExecutionConfiguration(DAY, 300, "ts", 100),
                    null, null, io, java.time.Clock.systemUTC(), countedCpu);
            ResultFrame answer = request.submit(() -> engine.execute(canonical, hash)).get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertThat(answer.rows().get(0).get("bytes")).isEqualTo(30.0);
            assertThat(cpuSubmissions.get()).isGreaterThan(0);
        } finally { request.shutdownNow(); io.shutdownNow(); cpu.shutdownNow(); }
    }

    private static final long DAY = 86_400L;

    private final PortableFrameSerializer serializer = new PortableFrameSerializer();
    private final QueryHashGenerator hashGenerator = new QueryHashGenerator();

    private CanonicalQueryObject timeSeriesOverThreeDays() {
        HashComponents components = HashComponents.of(List.of("ts", "appName"), List.of("SUM(bytes)"), List.of());
        QueryMetadata metadata = QueryMetadata.timeSeries(300)
                .withMeasureAggregates(Map.of("bytes", AggregateFunction.SUM));
        return new CanonicalQueryObject(components, new TimeRange(0, 3 * DAY - 1),
                PostProcessing.none(), metadata, "FULL_SQL", List.of("traffic"), List.of());
    }

    private ResultFrame timeSeriesFrame(double bytes) {
        return ResultFrame.builder().column("ts", ColumnType.LONG).column("appName", ColumnType.STRING)
                .column("bytes", ColumnType.DOUBLE).row(0L, "netflix", bytes).build();
    }

    private ResultFrame emptyTimeSeriesFrame() {
        return ResultFrame.builder().column("ts", ColumnType.LONG).column("appName", ColumnType.STRING)
                .column("bytes", ColumnType.DOUBLE).build();
    }

    private CacheBackendPort failingBackend(ValkeyCacheBackendAdapter delegate,
                                            boolean failPresence, boolean failMultiGet, boolean failStore) {
        return new CacheBackendPort() {
            @Override public List<Boolean> existsForKeys(List<String> keys) {
                if (failPresence) throw new IllegalStateException("cache unavailable");
                return delegate.existsForKeys(keys);
            }
            @Override public List<Optional<ResultFrame>> multiGet(List<String> keys) {
                if (failMultiGet) throw new IllegalStateException("corrupt cache value");
                return delegate.multiGet(keys);
            }
            @Override public void store(String key, ResultFrame frame, Duration timeToLive) {
                if (failStore) throw new IllegalStateException("cache write failed");
                delegate.store(key, frame, timeToLive);
            }
            @Override public void evict(String key) { delegate.evict(key); }
            @Override public Optional<com.cascada.cache.domain.models.validation.ValidationBaseline> loadValidationBaseline() {
                return delegate.loadValidationBaseline();
            }
            @Override public void saveValidationBaseline(com.cascada.cache.domain.models.validation.ValidationBaseline baseline,
                                                         Duration timeToLive) {
                delegate.saveValidationBaseline(baseline, timeToLive);
            }
            @Override public CacheSizeReport sizeReport() { return delegate.sizeReport(); }
            @Override public long flush(com.cascada.cache.domain.models.admin.CacheScope scope) {
                return delegate.flush(scope);
            }
        };
    }

    @Test
    void partialHitMergesCachedBucketsWithTheSparkGap() {
        CanonicalQueryObject canonical = globalAggregateOverThreeDays();
        QueryHash hash = hashGenerator.generateQueryHash(canonical, 300);

        ValkeyCacheBackendAdapter backend = valkey.cache(serializer);
        // Cache day 0 and day 1; leave day 2 to be computed by the (fake) Spark gap.
        backend.store(CacheKeyFactory.buildBucketKey(hash, 0L, DAY), appFrame("netflix", 10), Duration.ofDays(1));
        backend.store(CacheKeyFactory.buildBucketKey(hash, DAY, DAY), appFrame("netflix", 20), Duration.ofDays(1));

        AtomicInteger sparkCallCount = new AtomicInteger();
        QueryExecutorPort fakeSpark = sql -> {
            sparkCallCount.incrementAndGet();
            return appFrame("netflix", 30); // the day-2 gap result
        };
        GapQueryRewriterPort fakeRewriter = (physicalSql, gapPlan) -> "GAP_SQL";

        CacheExecutionEngine engine = new CacheExecutionEngine(
                backend, fakeSpark, fakeRewriter, CacheExecutionConfiguration.defaults());

        ResultFrame result = engine.execute(canonical, hash);

        assertThat(sparkCallCount.get()).isEqualTo(1); // only the gap, not the whole range
        assertThat(result.rowCount()).isEqualTo(1);
        assertThat(result.rows().get(0).get("appName")).isEqualTo("netflix");
        assertThat(((Number) result.rows().get(0).get("bytes")).doubleValue()).isEqualTo(60.0);
    }

    @Test
    void zeroCacheHitsBypassToDirectSparkWithTheOriginalSql() {
        CanonicalQueryObject canonical = globalAggregateOverThreeDays();
        QueryHash hash = hashGenerator.generateQueryHash(canonical, 300);
        ValkeyCacheBackendAdapter backend = valkey.cache(serializer);

        StringBuilder seenSql = new StringBuilder();
        QueryExecutorPort fakeSpark = sql -> {
            seenSql.append(sql);
            return appFrame("netflix", 99);
        };
        GapQueryRewriterPort fakeRewriter = (physicalSql, gapPlan) -> "GAP_SQL";

        CacheExecutionEngine engine = new CacheExecutionEngine(
                backend, fakeSpark, fakeRewriter, CacheExecutionConfiguration.defaults());
        ResultFrame result = engine.execute(canonical, hash);

        assertThat(seenSql.toString()).isEqualTo("FULL_SQL");
        assertThat(((Number) result.rows().get(0).get("bytes")).doubleValue()).isEqualTo(99.0);
    }

    @Test
    void coldTimeSeriesQueryRunsTheOriginalSqlOnceAndNeverWrites() {
        HashComponents components = HashComponents.of(List.of("ts", "appName"), List.of("SUM(bytes)"), List.of());
        CanonicalQueryObject canonical = new CanonicalQueryObject(components, new TimeRange(0, 3 * DAY - 1),
                PostProcessing.none(), QueryMetadata.timeSeries(300), "FULL_SQL", List.of("traffic"), List.of());
        QueryHash hash = hashGenerator.generateQueryHash(canonical, 300);
        ValkeyCacheBackendAdapter backend = valkey.cache(serializer);
        AtomicInteger calls = new AtomicInteger();
        QueryExecutorPort fakeSpark = sql -> {
            calls.incrementAndGet();
            return ResultFrame.builder().column("ts", ColumnType.LONG).column("appName", ColumnType.STRING)
                    .column("bytes", ColumnType.DOUBLE).row(0L, "netflix", 99.0).build();
        };
        CacheExecutionEngine engine = new CacheExecutionEngine(backend, fakeSpark,
                (physicalSql, gapPlan) -> "GAP_SQL", CacheExecutionConfiguration.defaults());

        engine.execute(canonical, hash);
        engine.execute(canonical, hash);

        assertThat(calls.get()).isEqualTo(2);
        assertThat(backend.sizeReport().bucketCount()).isZero();
    }

    @Test
    void mergeServicePreservesEqualContributionsFromDisjointBuckets() {
        // Equal values from disjoint buckets are independent contributions, not duplicates.
        FrameMergeService merge = new FrameMergeService(300, "ts");
        CanonicalQueryObject canonical = globalAggregateOverThreeDays();
        ResultFrame fromCache = appFrame("netflix", 10);
        ResultFrame fromSpark = appFrame("netflix", 10); // equal contribution from a different bucket
        ResultFrame merged = merge.mergeAndReconstruct(List.of(fromCache, fromSpark), canonical);
        assertThat(((Number) merged.rows().get(0).get("bytes")).doubleValue()).isEqualTo(20.0);
    }

    @Test
    void emptyGapPlanReportsNoGaps() {
        assertThat(new GapPlan(java.util.Optional.empty(), List.of(), java.util.Optional.empty()).hasGaps())
                .isFalse();
    }

    @Test
    void cachePresenceOutageFallsBackToTheOriginalAuthoritativeQuery() {
        CanonicalQueryObject canonical = globalAggregateOverThreeDays();
        QueryHash hash = hashGenerator.generateQueryHash(canonical, 300);
        ValkeyCacheBackendAdapter delegate = valkey.cache(serializer);
        CacheBackendPort unavailable = failingBackend(delegate, true, false, false);
        AtomicInteger calls = new AtomicInteger();
        QueryExecutorPort spark = sql -> {
            assertThat(sql).isEqualTo("FULL_SQL");
            calls.incrementAndGet();
            return appFrame("netflix", 99);
        };

        ResultFrame result = new CacheExecutionEngine(unavailable, spark, (sql, plan) -> "GAP_SQL",
                CacheExecutionConfiguration.defaults()).execute(canonical, hash);

        assertThat(calls.get()).isEqualTo(1);
        assertThat(((Number) result.rows().get(0).get("bytes")).doubleValue()).isEqualTo(99.0);
    }

    @Test
    void cacheDecodeFailureFallsBackToTheOriginalAuthoritativeQuery() {
        CanonicalQueryObject canonical = globalAggregateOverThreeDays();
        QueryHash hash = hashGenerator.generateQueryHash(canonical, 300);
        ValkeyCacheBackendAdapter delegate = valkey.cache(serializer);
        for (long day : List.of(0L, DAY, 2 * DAY)) {
            delegate.store(CacheKeyFactory.buildBucketKey(hash, day, DAY), appFrame("netflix", 1), Duration.ofDays(1));
        }
        CacheBackendPort corrupt = failingBackend(delegate, false, true, false);
        QueryExecutorPort spark = sql -> {
            assertThat(sql).isEqualTo("FULL_SQL");
            return appFrame("netflix", 77);
        };

        ResultFrame result = new CacheExecutionEngine(corrupt, spark, (sql, plan) -> "GAP_SQL",
                CacheExecutionConfiguration.defaults()).execute(canonical, hash);

        assertThat(((Number) result.rows().get(0).get("bytes")).doubleValue()).isEqualTo(77.0);
    }

    @Test
    void coldQueryIsAnsweredDirectlyWithoutTouchingTheWritePath() {
        CanonicalQueryObject canonical = timeSeriesOverThreeDays();
        QueryHash hash = hashGenerator.generateQueryHash(canonical, 300);
        CacheBackendPort writeFailing = failingBackend(
                valkey.cache(serializer), false, false, true);
        AtomicInteger sparkCalls = new AtomicInteger();
        QueryExecutorPort spark = sql -> {
            sparkCalls.incrementAndGet();
            if (sql.equals("FULL_SQL")) return timeSeriesFrame(123.0);
            return timeSeriesFrame(10.0);
        };

        ResultFrame result = new CacheExecutionEngine(writeFailing, spark, (sql, plan) -> "GAP_SQL",
                CacheExecutionConfiguration.defaults()).execute(canonical, hash);

        assertThat(sparkCalls.get()).isEqualTo(1);
        assertThat(((Number) result.rows().get(0).get("bytes")).doubleValue()).isEqualTo(123.0);
    }

    @Test
    void coldQueryKeepsSchemaWhenEverySparkBucketIsEmpty() {
        CanonicalQueryObject canonical = timeSeriesOverThreeDays();
        QueryHash hash = hashGenerator.generateQueryHash(canonical, 300);
        AtomicInteger calls = new AtomicInteger();
        QueryExecutorPort spark = sql -> {
            calls.incrementAndGet();
            return emptyTimeSeriesFrame();
        };

        ResultFrame result = new CacheExecutionEngine(valkey.cache(serializer), spark,
                (sql, plan) -> "GAP_SQL", CacheExecutionConfiguration.defaults()).execute(canonical, hash);

        assertThat(calls.get()).isEqualTo(1);
        assertThat(result.rowCount()).isZero();
        assertThat(result.columnNames()).containsExactly("ts", "appName", "bytes");
    }

    @Test
    void incompatibleCachedAndGapFramesFallBackToTheOriginalQuery() {
        CanonicalQueryObject canonical = timeSeriesOverThreeDays();
        QueryHash hash = hashGenerator.generateQueryHash(canonical, 300);
        ValkeyCacheBackendAdapter backend = valkey.cache(serializer);
        backend.store(CacheKeyFactory.buildBucketKey(hash, 0L, DAY), timeSeriesFrame(10.0), Duration.ofDays(1));
        backend.store(CacheKeyFactory.buildBucketKey(hash, DAY, DAY), timeSeriesFrame(20.0), Duration.ofDays(1));
        AtomicInteger calls = new AtomicInteger();
        QueryExecutorPort spark = sql -> {
            calls.incrementAndGet();
            if (sql.equals("GAP_SQL")) {
                return incompatibleTimeSeriesFrame();
            }
            assertThat(sql).isEqualTo("FULL_SQL");
            return timeSeriesFrame(123.0);
        };

        ResultFrame result = new CacheExecutionEngine(backend, spark, (sql, plan) -> "GAP_SQL",
                CacheExecutionConfiguration.defaults()).execute(canonical, hash);

        assertThat(calls.get()).isEqualTo(2);
        assertThat(((Number) result.rows().get(0).get("bytes")).doubleValue()).isEqualTo(123.0);
    }

    @Test
    void authoritativeExecutorFailureIsPropagatedWithoutRetry() {
        CanonicalQueryObject canonical = globalAggregateOverThreeDays();
        QueryHash hash = hashGenerator.generateQueryHash(canonical, 300);
        CacheBackendPort unavailable = failingBackend(
                valkey.cache(serializer), true, false, false);
        IllegalStateException authoritativeFailure = new IllegalStateException("authoritative query failed");
        AtomicInteger calls = new AtomicInteger();
        QueryExecutorPort spark = sql -> {
            assertThat(sql).isEqualTo("FULL_SQL");
            calls.incrementAndGet();
            throw authoritativeFailure;
        };

        assertThatThrownBy(() -> new CacheExecutionEngine(unavailable, spark, (sql, plan) -> "GAP_SQL",
                CacheExecutionConfiguration.defaults()).execute(canonical, hash))
                .isSameAs(authoritativeFailure);
        assertThat(calls.get()).isEqualTo(1);
    }

    private ResultFrame incompatibleTimeSeriesFrame() {
        return ResultFrame.builder().column("ts", ColumnType.LONG).column("different", ColumnType.STRING)
                .column("bytes", ColumnType.DOUBLE).row(0L, "unexpected", 10.0).build();
    }

    @Test
    void cacheReadResponseLengthMismatchFallsBackToOriginalSql() {
        CanonicalQueryObject canonical = globalAggregateOverThreeDays();
        QueryHash hash = hashGenerator.generateQueryHash(canonical, 300);
        CacheBackendPort malformedPresence = new CacheBackendPort() {
            @Override public List<Boolean> existsForKeys(List<String> keys) {
                return keys.stream().map(key -> true).toList();
            }
            @Override public List<Optional<ResultFrame>> multiGet(List<String> keys) {
                return List.of(Optional.empty());
            }
            @Override public void store(String key, ResultFrame frame, Duration timeToLive) { }
            @Override public void evict(String key) { }
            @Override public Optional<com.cascada.cache.domain.models.validation.ValidationBaseline> loadValidationBaseline() { return Optional.empty(); }
            @Override public void saveValidationBaseline(com.cascada.cache.domain.models.validation.ValidationBaseline baseline, Duration timeToLive) { }
            @Override public CacheSizeReport sizeReport() { return CacheSizeReport.empty(); }
            @Override public long flush(com.cascada.cache.domain.models.admin.CacheScope scope) { return 0; }
        };
        AtomicInteger fullCalls = new AtomicInteger();
        QueryExecutorPort spark = sql -> {
            assertThat(sql).isEqualTo("FULL_SQL");
            fullCalls.incrementAndGet();
            return appFrame("netflix", 12);
        };

        ResultFrame result = new CacheExecutionEngine(malformedPresence, spark, (sql, plan) -> "GAP_SQL",
                CacheExecutionConfiguration.defaults()).execute(canonical, hash);

        assertThat(fullCalls.get()).isEqualTo(1);
        assertThat(((Number) result.rows().get(0).get("bytes")).doubleValue()).isEqualTo(12.0);
    }

    @Test
    void malformedPresenceLengthFallsBackToOriginalSql() {
        CanonicalQueryObject canonical = globalAggregateOverThreeDays();
        QueryHash hash = hashGenerator.generateQueryHash(canonical, 300);
        CacheBackendPort malformedPresence = new CacheBackendPort() {
            @Override public List<Boolean> existsForKeys(List<String> keys) { return List.of(true); }
            @Override public List<Optional<ResultFrame>> multiGet(List<String> keys) {
                throw new AssertionError("MGET must not run with a malformed presence mask");
            }
            @Override public void store(String key, ResultFrame frame, Duration timeToLive) { }
            @Override public void evict(String key) { }
            @Override public Optional<com.cascada.cache.domain.models.validation.ValidationBaseline> loadValidationBaseline() { return Optional.empty(); }
            @Override public void saveValidationBaseline(com.cascada.cache.domain.models.validation.ValidationBaseline baseline, Duration timeToLive) { }
            @Override public CacheSizeReport sizeReport() { return CacheSizeReport.empty(); }
            @Override public long flush(com.cascada.cache.domain.models.admin.CacheScope scope) { return 0; }
        };
        AtomicInteger fullCalls = new AtomicInteger();
        QueryExecutorPort spark = sql -> {
            assertThat(sql).isEqualTo("FULL_SQL");
            fullCalls.incrementAndGet();
            return appFrame("netflix", 13);
        };

        ResultFrame result = new CacheExecutionEngine(malformedPresence, spark, (sql, plan) -> "GAP_SQL",
                CacheExecutionConfiguration.defaults()).execute(canonical, hash);

        assertThat(fullCalls.get()).isEqualTo(1);
        assertThat(((Number) result.rows().get(0).get("bytes")).doubleValue()).isEqualTo(13.0);
    }

    @Test
    void excessivelyLargeWindowBypassesBeforeMaterializingBucketKeys() {
        long end = (long) (TimeBucketCalculator.MAX_BUCKETS_PER_PLAN + 1) * DAY - 1;
        CanonicalQueryObject canonical = new CanonicalQueryObject(
                HashComponents.of(List.of("appName"), List.of("SUM(bytes)"), List.of()),
                new TimeRange(0, end), PostProcessing.none(), QueryMetadata.globalAggregate(),
                "FULL_SQL", List.of("traffic"), List.of());
        CacheBackendPort unusedCache = new CacheBackendPort() {
            @Override public List<Boolean> existsForKeys(List<String> keys) {
                throw new AssertionError("oversized query must skip cache enumeration");
            }
            @Override public List<Optional<ResultFrame>> multiGet(List<String> keys) { throw new AssertionError(); }
            @Override public void store(String key, ResultFrame frame, Duration timeToLive) { throw new AssertionError(); }
            @Override public void evict(String key) { }
            @Override public Optional<com.cascada.cache.domain.models.validation.ValidationBaseline> loadValidationBaseline() { return Optional.empty(); }
            @Override public void saveValidationBaseline(com.cascada.cache.domain.models.validation.ValidationBaseline baseline, Duration timeToLive) { }
            @Override public CacheSizeReport sizeReport() { return CacheSizeReport.empty(); }
            @Override public long flush(com.cascada.cache.domain.models.admin.CacheScope scope) { return 0; }
        };
        QueryExecutorPort spark = sql -> {
            assertThat(sql).isEqualTo("FULL_SQL");
            return appFrame("netflix", 14);
        };

        ResultFrame result = new CacheExecutionEngine(unusedCache, spark, (sql, plan) -> "GAP_SQL",
                CacheExecutionConfiguration.defaults()).execute(canonical,
                hashGenerator.generateQueryHash(canonical, 300));

        assertThat(((Number) result.rows().get(0).get("bytes")).doubleValue()).isEqualTo(14.0);
    }
    @Test
    void propagatesRequestCancellationToTheParallelSparkGap() {
        var canonical = timeSeriesOverThreeDays();
        QueryHash queryHash = hashGenerator.generateQueryHash(canonical, 300);
        var backend = valkey.cache(serializer);
        backend.store(CacheKeyFactory.buildBucketKey(queryHash, 0, DAY), timeSeriesFrame(10), Duration.ofDays(1));
        var cancellation = new com.cascada.cache.domain.models.cancellation.QueryCancellation();
        AtomicInteger observed = new AtomicInteger();
        QueryExecutorPort executor = sql -> {
            assertThat(com.cascada.cache.domain.models.cancellation.QueryExecutionScope.current()).contains(cancellation);
            observed.incrementAndGet();
            return timeSeriesFrame(20);
        };
        try (var scope = new com.cascada.cache.domain.models.cancellation.QueryExecutionScope(cancellation)) {
            new CacheExecutionEngine(backend, executor, (sql, gap) -> "GAP_SQL", CacheExecutionConfiguration.defaults())
                    .execute(canonical, queryHash);
        }
        assertThat(observed.get()).isPositive();
    }
}
