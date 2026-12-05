package com.cascada.cache.domain.services.cube;

import com.cascada.cache.domain.models.cube.CubeColumnType;
import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.models.query.ExactCubePlan;
import com.cascada.cache.domain.models.query.BucketCubeBinding;
import com.cascada.cache.domain.models.query.BucketSourceBinding;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.merge.AverageIngredients;
import com.cascada.cache.domain.models.cube.CubeOperation;
import java.util.EnumMap;
import java.util.concurrent.Executor;
import com.cascada.cache.domain.models.query.ExactCubeTrace;
import com.cascada.cache.domain.models.query.QueryResult;
import com.cascada.cache.domain.ports.in.ExecuteCachedQueryUseCase;
import com.cascada.cache.domain.ports.out.ExactCubeSqlPort;
import com.cascada.cache.domain.ports.out.ExactCubeStorePort;
import com.cascada.cache.domain.ports.out.LatestQueryExecutorPort;
import com.cascada.cache.domain.models.cube.ExactCubeFragment;
import com.cascada.cache.domain.models.cube.CubePopulation;
import com.cascada.cache.domain.models.cube.ExactCubeQuery;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.ExactCubeSource;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.time.BucketMath;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.logging.Logger;

/** Coordinates the opt-in cube route using ordinary current-data reads. */
public final class ExactCubeExecution {
    private static final Logger LOGGER = Logger.getLogger(ExactCubeExecution.class.getName());
    private final ExactCubeSqlPort sql;
    private final ExactCubeStorePort store;
    private final LatestQueryExecutorPort executor;
    private final BucketSourceResolver sources;
    private final Clock clock;
    private final long bucketSeconds;
    private final int mergeWorkers;
    private final Executor mergeExecutor;

    public ExactCubeExecution(ExactCubeSqlPort sql, ExactCubeStorePort store, LatestQueryExecutorPort executor,
                              BucketSourceResolver sources, Clock clock, long bucketSeconds,
                              int mergeWorkers, Executor mergeExecutor) {
        this.sql = sql;
        this.store = store;
        this.executor = executor;
        this.sources = sources;
        this.clock = clock;
        this.bucketSeconds = bucketSeconds;
        this.mergeWorkers = mergeWorkers;
        this.mergeExecutor = mergeExecutor;
    }

    public QueryResult execute(String physicalSql, Optional<CanonicalQueryObject> canonical,
                               ExecuteCachedQueryUseCase ordinary) {
        canonical.ifPresent(ordinary::observeDemand);
        var recognized = sql.recognize(physicalSql);
        var ordinaryPath = canonical.filter(ordinary::permitsBucketReads).flatMap(query -> sql.ordinarySource(physicalSql));
        var observed = recognized.map(ExactCubeQuery::path).or(() -> ordinaryPath).flatMap(sources::observe);
        var binding = observed.filter(source -> ordinaryPath.filter(source.path()::equals).isPresent())
                .flatMap(sources::certifiedSource);
        Supplier<QueryResult> existing = () -> binding.isPresent()
                ? ordinary.executeCertified(canonical.orElseThrow(), binding.get())
                : new QueryResult(executor.execute(physicalSql), false);
        var complete = binding.flatMap(source -> ordinary.tryReadComplete(canonical.orElseThrow(), source));
        if (complete.isPresent()) return complete.get();
        if (recognized.isEmpty()) return existing("unproven-sql-shape", existing);
        if (observed.isEmpty()) return existing("source-metadata-unavailable", existing);

        var query = recognized.get();
        var source = observed.get();
        var population = new CubePopulation(source, query.timeColumn(), query.predicate(), query.input());
        String rejection = rejection(query, source);
        if (rejection != null) return direct(physicalSql, rejection, List.of(), List.of(), 0);
        return executeObserved(physicalSql, query, population, existing);
    }

    private static QueryResult existing(String reason, Supplier<QueryResult> fallback) {
        QueryResult result = fallback.get();
        LOGGER.fine(() -> "Exact cube declined: " + reason
                + ", executed=" + (result.servedThroughCache() ? "ordinary-cache" : "spark"));
        return new QueryResult(result.frame(), result.servedThroughCache(), new ExactCubeTrace(
                "existing", reason, List.of(), List.of(), null, 0));
    }

    private String rejection(ExactCubeQuery query, ExactCubeSource source) {
        var interval = query.interval();
        if (interval.end() > clock.instant().getEpochSecond()) {
            return "window-ends-in-future";
        }
        CubeColumnType inputType = source.types().get(query.input());
        if (source.types().get(query.timeColumn()) != CubeColumnType.LONG
                || inputType == null || !inputType.isIntegral() || inputType == CubeColumnType.LONG) {
            return "unproven-integral-type";
        }
        for (var predicate : query.predicateTypes().entrySet()) {
            if (!predicate.getValue().accepts(source.types().get(predicate.getKey()))) {
                return "unproven-predicate-type";
            }
        }
        if (!query.groupAliases().isEmpty() && (!source.groupByAliases()
                || query.groupAliases().stream().anyMatch(alias ->
                    source.types().keySet().stream().anyMatch(alias::equalsIgnoreCase)))) {
            return "unproven-group-alias";
        }
        if (query.grain().stream().anyMatch(name -> !ExactCubePlanChecker.validKeyType(source.types().get(name)))) {
            return "unproven-group-key-type";
        }
        return null;
    }

    private QueryResult executeObserved(String physicalSql, ExactCubeQuery query, CubePopulation population,
                                        Supplier<QueryResult> existingRoute) {
        var reads = new ArrayList<ExactCubeFragment>();
        var submitted = new ArrayList<String>();
        long planningStarted = System.nanoTime();
        long planningNanos = 0;
        String failureReason = null;
        try {
            var candidates = new ArrayList<>(store.candidates(population, query.interval(), query.grain(), query.measures()));
            if (ExactCubePlanChecker.mayNarrow(query, population)) {
                var grain = new LinkedHashSet<>(query.grain());
                grain.addAll(query.predicateTypes().keySet());
                candidates.addAll(store.candidates(ExactCubePlanChecker.unfiltered(population), query.interval(),
                        List.copyOf(grain), query.measures()));
            }
            long closedThrough = BucketMath.floor(clock.instant().getEpochSecond(), bucketSeconds);
            candidates.removeIf(fragment -> fragment.interval().end() > closedThrough
                    || !ExactCubePlanChecker.compatible(query, population, fragment, bucketSeconds));
            var certificates = certificates(population, candidates);
            candidates.removeIf(fragment -> !fragment.sourceCertificate().equals(certificates.get(fragment.interval())));
            var selected = ExactCubePlanner.select(query, population, candidates, bucketSeconds);
            planningNanos = System.nanoTime() - planningStarted;
            if (selected.isPresent()) {
                return compose(query, population, selected.get(), reads, submitted, planningNanos);
            }
            failureReason = candidates.isEmpty() ? "no-manifest" : "no-beneficial-verified-cover";
        } catch (Exception failure) {
            QueryCancellation.rethrowIfCancelled(failure);
            failureReason = "recovery:" + failure.getClass().getSimpleName();
            LOGGER.fine(() -> "Exact cube restarted using current Delta data: " + failure.getMessage());
            return direct(physicalSql, failureReason, reads, submitted, planningNanos);
        }
        return existing(failureReason, existingRoute);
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
        var state = new ExactCubeState(query, population.source(), mergeWorkers, mergeExecutor);
        var cache = new LinkedHashMap<ExactCubeFragment, EnumSet<CubeMeasure>>();
        var residuals = new LinkedHashMap<CubeInterval, EnumSet<CubeMeasure>>();
        for (CubeMeasure measure : query.measures().stream().sorted().toList()) {
            for (var edge : plan.covers().get(measure)) {
                if (edge.fragment() == null) {
                    residuals.computeIfAbsent(edge.interval(), ignored -> EnumSet.noneOf(CubeMeasure.class)).add(measure);
                } else {
                    cache.computeIfAbsent(edge.fragment(), ignored -> EnumSet.noneOf(CubeMeasure.class)).add(measure);
                }
            }
        }
        var fragments = List.copyOf(cache.keySet());
        store.visitBuckets(fragments, (index, value) -> {
            if (index != reads.size() || index >= fragments.size()) {
                throw new IllegalStateException("invalid cube bucket delivery order");
            }
            var fragment = fragments.get(index);
            var frame = value.orElseThrow(() ->
                    new IllegalStateException("missing or changed bucket " + fragment.bucketKey()));
            reads.add(fragment);
            if (frame.rowCount() != fragment.rows()) throw new IllegalStateException("bucket row count mismatch");
            String alias = fragment.averageAlias();
            var columns = new EnumMap<CubeMeasure, String>(CubeMeasure.class);
            for (CubeMeasure measure : cache.get(fragment)) {
                columns.put(measure, measure == CubeMeasure.SUM
                        ? AverageIngredients.sumColumn(alias) : AverageIngredients.countColumn(alias));
            }
            state.add(frame, fragment.grain(), fragment.grain(), AverageIngredients.countColumn(alias), columns,
                    fragment.population().equals(population) ? List.of() : query.keyFilters());
        });
        if (reads.size() != fragments.size()) throw new IllegalStateException("incomplete cube bucket delivery");
        var source = population.source();
        for (var entry : residuals.entrySet()) {
            String residual = sql.stateStatement(query, entry.getKey(), entry.getValue());
            submitted.add(residual);
            var columns = new EnumMap<CubeMeasure, String>(CubeMeasure.class);
            for (CubeMeasure measure : entry.getValue()) columns.put(measure, measure.stateLabel());
            var keys = java.util.stream.IntStream.range(0, query.grain().size()).mapToObj(i -> "cube_k" + i).toList();
            state.add(executor.execute(residual), query.grain(), keys, "cube_rows", columns, List.of());
        }
        var result = state.finish();
        String outer = null;
        if (query.outerSql() != null) {
            outer = query.outerSql();
            var types = query.projections().stream().map(projection -> switch (projection.operation()) {
                case KEY -> source.types().get(projection.column());
                case SUM, COUNT -> CubeColumnType.LONG;
                case AVG -> CubeColumnType.DOUBLE;
            }).toList();
            result = executor.executeWithAggregate(outer, query.outerRelation(), result, types);
        }
        var current = certificates(population, reads);
        if (reads.stream().anyMatch(fragment -> !fragment.sourceCertificate().equals(current.get(fragment.interval())))) {
            throw new IllegalStateException("cached source population changed");
        }
        QueryCancellation.requireCurrentActive();
        return new QueryResult(result, true, trace("exact-cube", "verified", reads, submitted, outer, planningNanos));
    }

    /** Only ordinary AVG buckets with the original grouping columns can be indexed. */
    public Optional<BucketCubeBinding> bindWarmBucket(String physicalSql, ExactCubeSource source) {
        var recognized = sql.recognize(physicalSql);
        if (recognized.isEmpty()) return Optional.empty();
        var query = recognized.get();
        if (query.outerSql() != null || !query.groupAliases().isEmpty()) return Optional.empty();
        var averages = query.projections().stream().filter(p -> p.operation() == CubeOperation.AVG).toList();
        if (averages.size() != 1 || !query.grain().stream().allMatch(key -> query.projections().stream()
                .anyMatch(p -> p.operation() == CubeOperation.KEY && p.column().equals(key) && p.label().equals(key)))) {
            return Optional.empty();
        }
        if (!query.path().equals(source.path()) || rejection(query, source) != null) return Optional.empty();
        return Optional.of(new BucketCubeBinding(
                new CubePopulation(source, query.timeColumn(), query.predicate(), query.input()),
                query.grain(), averages.getFirst().label()));
    }

    public Optional<BucketSourceBinding> warmSource(String physicalSql) {
        return sql.ordinarySource(physicalSql).flatMap(sources::observe).flatMap(sources::certifiedSource);
    }

    public Optional<String> certificate(BucketSourceBinding source, CubeInterval interval) {
        return Optional.ofNullable(executor.certifyBuckets(source.source(), source.timeColumn(), List.of(interval))
                .get(interval));
    }

    public boolean storeWarmBucket(String key, ResultFrame frame, Duration ttl, String generation,
                                   CubeInterval interval, BucketCubeBinding binding, String certificate) {
        return store.storeBucket(key, frame, ttl, generation, binding.population(),
                interval, binding.grain(), binding.averageAlias(), certificate);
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
