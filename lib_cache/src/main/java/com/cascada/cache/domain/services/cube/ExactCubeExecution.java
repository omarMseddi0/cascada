package com.cascada.cache.domain.services.cube;

import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.models.cancellation.QueryExecutionScope;
import com.cascada.cache.domain.models.cube.CubeColumnType;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.CubePopulation;
import com.cascada.cache.domain.models.cube.ExactCubeFragment;
import com.cascada.cache.domain.models.cube.ExactCubeQuery;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.key.CacheKeyFactory;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.query.ExactCubePlan;
import com.cascada.cache.domain.models.query.ExactCubeTrace;
import com.cascada.cache.domain.models.query.QueryResult;
import com.cascada.cache.domain.models.time.BucketMath;
import com.cascada.cache.domain.ports.out.ExactCubeSqlPort;
import com.cascada.cache.domain.ports.out.LatestQueryExecutorPort;
import com.cascada.cache.domain.ports.out.ReadExactCubePort;
import com.cascada.cache.domain.services.query.CachedQueryOperations;
import java.time.Clock;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.logging.Logger;
import java.util.stream.IntStream;

/** Coordinates the opt-in cube route using ordinary current-data reads. */
public final class ExactCubeExecution {
    private static final Logger LOGGER = Logger.getLogger(ExactCubeExecution.class.getName());
    private final ExactCubeSqlPort sql;
    private final ReadExactCubePort store;
    private final LatestQueryExecutorPort executor;
    private final BucketSourceResolver sources;
    private final Clock clock;
    private final long bucketSeconds;
    private final int mergeWorkers;
    private final Executor mergeExecutor;
    private final Executor gapExecutor;

    public ExactCubeExecution(ExactCubeSqlPort sql, ReadExactCubePort store, LatestQueryExecutorPort executor,
                              BucketSourceResolver sources, Clock clock, long bucketSeconds,
                              int mergeWorkers, Executor mergeExecutor, Executor gapExecutor) {
        this.sql = sql;
        this.store = store;
        this.executor = executor;
        this.sources = sources;
        this.clock = clock;
        this.bucketSeconds = bucketSeconds;
        this.mergeWorkers = mergeWorkers;
        this.mergeExecutor = mergeExecutor;
        this.gapExecutor = gapExecutor;
    }

    public QueryResult execute(String physicalSql, Optional<CanonicalQueryObject> canonical,
                               CachedQueryOperations ordinary) {
        canonical.ifPresent(ordinary::observeDemand);
        var recognizedQuery = sql.recognize(physicalSql);
        var ordinarySourcePath = canonical.filter(ordinary::permitsBucketReads)
                .flatMap(query -> sql.ordinarySource(physicalSql));
        var observedSource = recognizedQuery.map(ExactCubeQuery::path)
                .or(() -> ordinarySourcePath)
                .flatMap(sources::observe);
        var certifiedSource = observedSource
                .filter(source -> ordinarySourcePath.filter(source.path()::equals).isPresent())
                .flatMap(sources::certifiedSource);
        Supplier<QueryResult> ordinaryRoute = () -> certifiedSource.isPresent()
                ? ordinary.executeCertified(canonical.orElseThrow(), certifiedSource.get())
                : new QueryResult(executor.execute(physicalSql), false);
        var completeBucketAnswer = certifiedSource.flatMap(
                source -> ordinary.tryReadComplete(canonical.orElseThrow(), source));
        if (completeBucketAnswer.isPresent()) {
            return completeBucketAnswer.get();
        }
        if (recognizedQuery.isEmpty()) {
            return executeOrdinaryRoute("unproven-sql-shape", ordinaryRoute);
        }
        if (observedSource.isEmpty()) {
            return executeOrdinaryRoute("source-metadata-unavailable", ordinaryRoute);
        }

        var query = recognizedQuery.get();
        var source = observedSource.get();
        var population = CubePopulation.builder()
                .source(source)
                .timeColumn(query.timeColumn())
                .predicate(query.predicate())
                .input(query.input())
                .build();
        var rejection = ExactCubeEligibility.rejection(query, source, clock.instant().getEpochSecond());
        if (rejection.isPresent()) {
            return direct(physicalSql, rejection.orElseThrow(), List.of(), List.of(), 0);
        }
        var hash = certifiedSource.flatMap(binding -> canonical).map(ordinary::queryHash);
        Predicate<ExactCubeFragment> own = hash.isEmpty() ? fragment -> false : fragment ->
                fragment.bucketKey().equals(CacheKeyFactory.buildCertifiedBucketKey(hash.orElseThrow(),
                        fragment.interval().start(), bucketSeconds, fragment.sourceCertificate()));
        return executeObserved(physicalSql, query, population, ordinaryRoute, own);
    }

    private static QueryResult executeOrdinaryRoute(String reason, Supplier<QueryResult> ordinaryRoute) {
        QueryResult result = ordinaryRoute.get();
        LOGGER.fine(() -> "Exact cube declined: " + reason
                + ", executed=" + (result.servedThroughCache() ? "ordinary-cache" : "spark"));
        return new QueryResult(result.frame(), result.servedThroughCache(), new ExactCubeTrace(
                "existing", reason, List.of(), List.of(), null, 0));
    }

    private QueryResult executeObserved(String physicalSql, ExactCubeQuery query, CubePopulation population,
                                        Supplier<QueryResult> ordinaryRoute, Predicate<ExactCubeFragment> own) {
        var reads = new ArrayList<ExactCubeFragment>();
        var submitted = new ArrayList<String>();
        long planningStarted = System.nanoTime();
        long planningNanos = 0;
        String routeReason;
        try {
            var candidates = verifiedCandidates(query, population);
            var selectedPlan = ExactCubePlanner.select(query, population, candidates, bucketSeconds, own);
            planningNanos = System.nanoTime() - planningStarted;
            if (selectedPlan.isPresent()) {
                return compose(query, population, selectedPlan.get(), reads, submitted, planningNanos);
            }
            routeReason = candidates.isEmpty() ? "no-manifest" : "no-complete-measure-coverage";
        } catch (Exception failure) {
            QueryCancellation.rethrowIfCancelled(failure);
            routeReason = "recovery:" + failure.getClass().getSimpleName();
            LOGGER.fine(() -> "Exact cube restarted using current Delta data: " + failure.getMessage());
            return direct(physicalSql, routeReason, reads, submitted, planningNanos);
        }
        return executeOrdinaryRoute(routeReason, ordinaryRoute);
    }

    private List<ExactCubeFragment> verifiedCandidates(ExactCubeQuery query, CubePopulation population) {
        var candidates = new ArrayList<>(
                store.candidates(population, query.interval(), query.grain(), query.measures()));
        if (ExactCubePlanChecker.mayNarrow(query, population)) {
            var grain = new LinkedHashSet<>(query.grain());
            query.keyFilters().forEach(filter -> grain.add(filter.column()));
            candidates.addAll(store.candidates(ExactCubePlanChecker.unfiltered(population), query.interval(),
                    List.copyOf(grain), query.measures()));
        }
        long closedThrough = BucketMath.floor(clock.instant().getEpochSecond(), bucketSeconds);
        candidates.removeIf(fragment -> fragment.interval().end() > closedThrough
                || !ExactCubePlanChecker.compatible(query, population, fragment, bucketSeconds));
        var certificates = certificates(population, candidates);
        candidates.removeIf(fragment -> !fragment.sourceCertificate().equals(certificates.get(fragment.interval())));
        return candidates;
    }

    private Map<CubeInterval, String> certificates(CubePopulation population, List<ExactCubeFragment> fragments) {
        return executor.certifyBuckets(population.source(), population.timeColumn(),
                fragments.stream().map(ExactCubeFragment::interval).distinct().toList());
    }

    private QueryResult compose(ExactCubeQuery query, CubePopulation population, ExactCubePlan plan,
                                List<ExactCubeFragment> reads, List<String> submitted, long planningNanos) {
        if (!ExactCubePlanChecker.valid(query, population, plan, bucketSeconds)) {
            throw new IllegalStateException("invalid cube cover");
        }
        boolean independent = query.measures().size() == 2
                && !plan.covers().get(CubeMeasure.SUM).equals(plan.covers().get(CubeMeasure.COUNT));
        var state = new ExactCubeState(query, independent, mergeWorkers, mergeExecutor);
        mergePlan(query, population, plan, state, reads, submitted);

        String outer = query.outerSql();
        var result = executeOuterQuery(query, population, state.finish());
        var current = certificates(population, reads);
        if (reads.stream().anyMatch(fragment -> !fragment.sourceCertificate().equals(current.get(fragment.interval())))) {
            throw new IllegalStateException("cached source population changed");
        }
        QueryCancellation.requireCurrentActive();
        return new QueryResult(result, true, trace("exact-cube", "verified", reads, submitted, outer, planningNanos));
    }

    private void mergePlan(ExactCubeQuery query, CubePopulation population, ExactCubePlan plan,
                           ExactCubeState state, List<ExactCubeFragment> reads, List<String> submitted) {
        var measuresByBucket = new LinkedHashMap<ExactCubeFragment, EnumSet<CubeMeasure>>();
        var residualMeasuresByInterval = new LinkedHashMap<CubeInterval, EnumSet<CubeMeasure>>();
        for (CubeMeasure measure : query.measures().stream().sorted().toList()) {
            for (var edge : plan.covers().get(measure)) {
                if (edge.fragment() != null) {
                    measuresByBucket.computeIfAbsent(edge.fragment(),
                            ignored -> EnumSet.noneOf(CubeMeasure.class)).add(measure);
                    continue;
                }
                residualMeasuresByInterval.computeIfAbsent(edge.interval(),
                        ignored -> EnumSet.noneOf(CubeMeasure.class)).add(measure);
            }
        }
        var ranges = new LinkedHashMap<EnumSet<CubeMeasure>, List<CubeInterval>>();
        residualMeasuresByInterval.forEach((interval, measures) ->
                ranges.computeIfAbsent(measures, ignored -> new ArrayList<>()).add(interval));

        // Only the requesting thread mutates the merge state. Spark jobs run alongside
        // Valkey reads, and are consumed in plan order regardless of completion order.
        var jobs = new LinkedHashMap<EnumSet<CubeMeasure>, CompletableFuture<ResultFrame>>();
        try {
            ranges.forEach((measures, intervals) -> {
                QueryCancellation.requireCurrentActive();
                var statement = sql.stateStatement(query, intervals, measures);
                submitted.add(statement);
                jobs.put(measures, CompletableFuture.supplyAsync(
                        QueryExecutionScope.propagate(() -> executor.execute(statement)), gapExecutor));
            });
            readBuckets(query, population, measuresByBucket, reads, state);
            var keyColumns = IntStream.range(0, query.grain().size())
                    .mapToObj(keyIndex -> "cube_k" + keyIndex).toList();
            jobs.forEach((measures, job) -> {
                var columns = new EnumMap<CubeMeasure, String>(CubeMeasure.class);
                measures.forEach(measure -> columns.put(measure, measure.stateLabel()));
                state.add(job.join(), query.grain(), keyColumns, "cube_rows", columns, List.of());
            });
        } catch (RuntimeException | Error failure) {
            // An invalidated payload must not leave Spark work racing the authoritative read.
            for (var job : jobs.values()) {
                job.handle((result, error) -> null).join();
            }
            throw failure;
        }
    }

    private ResultFrame executeOuterQuery(ExactCubeQuery query, CubePopulation population, ResultFrame aggregate) {
        if (query.outerSql() == null) {
            return aggregate;
        }
        var types = query.projections().stream().map(projection -> switch (projection.operation()) {
            case KEY -> population.source().types().get(projection.column());
            case SUM, COUNT -> CubeColumnType.LONG;
            case AVG -> CubeColumnType.DOUBLE;
        }).toList();
        return executor.executeWithAggregate(query.outerSql(), query.outerRelation(), aggregate, types);
    }

    private void readBuckets(ExactCubeQuery query, CubePopulation population,
                             Map<ExactCubeFragment, EnumSet<CubeMeasure>> measuresByBucket,
                             List<ExactCubeFragment> reads, ExactCubeState state) {
        var fragments = List.copyOf(measuresByBucket.keySet());
        store.visitBuckets(fragments, (index, value) -> {
            if (index != reads.size() || index >= fragments.size()) {
                throw new IllegalStateException("invalid cube bucket delivery order");
            }
            var fragment = fragments.get(index);
            var frame = value.orElseThrow(() ->
                    new IllegalStateException("missing or changed bucket " + fragment.bucketKey()));
            reads.add(fragment);
            if (frame.rowCount() != fragment.rows()) {
                throw new IllegalStateException("bucket row count mismatch");
            }
            var columns = new EnumMap<CubeMeasure, String>(CubeMeasure.class);
            for (CubeMeasure measure : measuresByBucket.get(fragment)) {
                columns.put(measure, fragment.columns().column(measure));
            }
            state.add(frame, fragment.grain(), fragment.grain(), fragment.columns().count(), columns,
                    fragment.population().equals(population) ? List.of() : query.keyFilters());
        });
        if (reads.size() != fragments.size()) {
            throw new IllegalStateException("incomplete cube bucket delivery");
        }
    }

    private QueryResult direct(String physicalSql, String reason,
                               List<ExactCubeFragment> reads, List<String> submitted, long planningNanos) {
        var result = executor.execute(physicalSql);
        return new QueryResult(result, false,
                new ExactCubeTrace("latest-spark", reason, reads, submitted, null, planningNanos));
    }

    private static ExactCubeTrace trace(String route, String reason,
                                         List<ExactCubeFragment> reads, List<String> submitted,
                                         String outer, long planningNanos) {
        LOGGER.fine(() -> "Exact cube route=" + route + " reason=" + reason
                + " generations=" + reads.stream().map(ExactCubeFragment::generation).toList()
                + " compressed_bytes=" + reads.stream().mapToLong(ExactCubeFragment::compressedBytes).sum()
                + " decoded_bytes=" + reads.stream().mapToLong(ExactCubeFragment::decodedBytes).sum()
                + " residuals=" + submitted.size() + " planning_ns=" + planningNanos);
        return new ExactCubeTrace(route, reason, reads, submitted, outer, planningNanos);
    }
}
