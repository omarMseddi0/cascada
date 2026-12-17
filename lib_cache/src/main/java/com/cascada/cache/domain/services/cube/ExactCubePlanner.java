package com.cascada.cache.domain.services.cube;

import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.CubePopulation;
import com.cascada.cache.domain.models.cube.ExactCubeFragment;
import com.cascada.cache.domain.models.cube.ExactCubeQuery;
import com.cascada.cache.domain.models.query.CubeCoverEdge;
import com.cascada.cache.domain.models.query.CubeCoverPosition;
import com.cascada.cache.domain.models.query.CubeCoverStep;
import com.cascada.cache.domain.models.query.ExactCubePlan;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;

/** Maximize time completely covered by cache, then same-query coverage, then minimize payload reads. */
public final class ExactCubePlanner {
    private ExactCubePlanner() {}

    public static Optional<ExactCubePlan> select(ExactCubeQuery query, CubePopulation population,
                                                 List<ExactCubeFragment> candidates, long bucketSeconds) {
        return select(query, population, candidates, bucketSeconds, fragment -> false);
    }

    static Optional<ExactCubePlan> select(ExactCubeQuery query, CubePopulation population,
                                          List<ExactCubeFragment> candidates, long bucketSeconds,
                                          Predicate<ExactCubeFragment> own) {
        var required = query.measures().stream().sorted().toList();
        if (required.isEmpty()) return Optional.empty();
        var order = Comparator.<ExactCubeFragment, Boolean>comparing(own::test).reversed()
                .thenComparing(f -> !f.population().equals(population))
                .thenComparingInt(f -> f.grain().size())
                .thenComparing(ExactCubeFragment::bucketKey)
                .thenComparing(ExactCubeFragment::generation);
        var groups = new LinkedHashMap<CubeInterval, Map<Set<CubeMeasure>, ExactCubeFragment>>();
        var standalone = EnumSet.noneOf(CubeMeasure.class);
        for (var fragment : candidates) {
            QueryCancellation.requireCurrentActive();
            if (Collections.disjoint(fragment.measures(), query.measures())
                    || !ExactCubePlanChecker.compatible(query, population, fragment, bucketSeconds)) continue;
            if (fragment.measures().size() == 1) standalone.addAll(fragment.measures());
            groups.computeIfAbsent(fragment.interval(), ignored -> new LinkedHashMap<>())
                    .merge(fragment.measures(), fragment,
                            (a, b) -> a == b || order.compare(a, b) <= 0 ? a : b);
        }
        // A COUNT-only bucket cannot save a scan for AVG unless SUM is also available.
        boolean independent = required.size() == 2 && standalone.containsAll(required);
        var starts = new TreeMap<Long, List<ExactCubeFragment>>();
        boolean singleBucketLayout = !independent;
        for (var entry : groups.entrySet()) {
            var interval = entry.getKey();
            for (var fragment : entry.getValue().values()) {
                if (!independent && !fragment.measures().containsAll(required)) continue;
                if (interval.end() - interval.start() != bucketSeconds) singleBucketLayout = false;
                starts.computeIfAbsent(interval.start(), ignored -> new ArrayList<>()).add(fragment);
            }
        }
        if (starts.isEmpty()) return Optional.empty();
        starts.values().forEach(list -> list.sort(order));

        if (singleBucketLayout) {
            var plan = alignedBuckets(query.interval(), starts, required);
            return ExactCubePlanChecker.valid(query, population, plan, bucketSeconds)
                    ? Optional.of(plan) : Optional.empty();
        }
        var points = new TreeSet<>(starts.keySet());
        points.add(query.interval().start());
        points.add(query.interval().end());
        groups.keySet().forEach(interval -> points.add(interval.end()));
        var best = independent ? independentCover(points, starts, required, own) : sharedCover(points, starts, own);
        if (best.coveredSeconds() == 0) return Optional.empty();
        var covers = new EnumMap<CubeMeasure, List<CubeCoverEdge>>(CubeMeasure.class);
        covers.put(required.getFirst(), cover(best, query.interval(), true));
        if (required.size() == 2) covers.put(required.getLast(), cover(best, query.interval(), false));
        var plan = new ExactCubePlan(Map.copyOf(covers));
        return ExactCubePlanChecker.valid(query, population, plan, bucketSeconds)
                ? Optional.of(plan) : Optional.empty();
    }

    // Every candidate here is one aligned, complete bucket supplying all requested measures.
    // Distinct starts cannot overlap, so each decision is local to that bucket.
    private static ExactCubePlan alignedBuckets(CubeInterval window,
            TreeMap<Long, List<ExactCubeFragment>> starts, List<CubeMeasure> required) {
        var edges = new ArrayList<CubeCoverEdge>();
        long cursor = window.start();
        for (var choices : starts.values()) {
            QueryCancellation.requireCurrentActive();
            var winner = choices.getFirst();
            var interval = winner.interval();
            if (cursor < interval.start()) edges.add(new CubeCoverEdge(new CubeInterval(cursor, interval.start()), null));
            edges.add(new CubeCoverEdge(interval, winner));
            cursor = interval.end();
        }
        if (cursor < window.end()) edges.add(new CubeCoverEdge(new CubeInterval(cursor, window.end()), null));
        var shared = List.copyOf(edges);
        var covers = new EnumMap<CubeMeasure, List<CubeCoverEdge>>(CubeMeasure.class);
        required.forEach(measure -> covers.put(measure, shared));
        return new ExactCubePlan(Map.copyOf(covers));
    }

    // Production SUM and AVG payloads have supporting counts. With shared reads,
    // jump straight to each endpoint, carrying the best preceding plan across gaps.
    private static CubeCoverStep sharedCover(TreeSet<Long> points, Map<Long, List<ExactCubeFragment>> starts,
                                              Predicate<ExactCubeFragment> own) {
        var arrivals = new HashMap<Long, CubeCoverStep>();
        var best = new CubeCoverStep(null, null, null, 0, 0, 0);
        for (long point : points) {
            QueryCancellation.requireCurrentActive();
            var arrival = arrivals.remove(point);
            if (arrival != null && arrival.preferredTo(best)) best = arrival;
            for (var fragment : starts.getOrDefault(point, List.of())) {
                long end = fragment.interval().end();
                long duration = end - point;
                var step = new CubeCoverStep(best, fragment, fragment, best.coveredSeconds() + duration,
                        best.ownSeconds() + (own.test(fragment) ? duration : 0), best.reads() + 1);
                if (step.preferredTo(arrivals.get(end))) arrivals.put(end, step);
            }
        }
        return best;
    }

    // Independent measures may occupy different spans. At each boundary only
    // their two occupied endpoints constrain the remaining choices.
    private static CubeCoverStep independentCover(TreeSet<Long> points, Map<Long, List<ExactCubeFragment>> starts,
                                                  List<CubeMeasure> required, Predicate<ExactCubeFragment> own) {
        long point = points.first();
        var plans = new LinkedHashMap<CubeCoverPosition, CubeCoverStep>();
        plans.put(new CubeCoverPosition(point, point), new CubeCoverStep(null, null, null, 0, 0, 0));
        List<ExactCubeFragment> occupied = Collections.singletonList(null);
        for (long next : points.tailSet(point, false)) {
            QueryCancellation.requireCurrentActive();
            var choices = starts.getOrDefault(point, List.of());
            var first = options(choices, required.getFirst());
            var second = options(choices, required.getLast());
            var arrivals = new LinkedHashMap<CubeCoverPosition, CubeCoverStep>();
            for (var entry : plans.entrySet()) {
                var position = entry.getKey();
                for (var a : position.first() == point ? first : occupied) {
                    QueryCancellation.requireCurrentActive();
                    for (var b : position.second() == point ? second : occupied) {
                        advance(arrivals, position, entry.getValue(), point, next, a, b, own);
                    }
                }
            }
            plans = arrivals;
            point = next;
        }
        return plans.get(new CubeCoverPosition(point, point));
    }

    private static List<ExactCubeFragment> options(List<ExactCubeFragment> choices, CubeMeasure measure) {
        var options = new ArrayList<ExactCubeFragment>();
        options.add(null); // No new read at this boundary.
        for (var fragment : choices) {
            if (fragment.measures().contains(measure)) options.add(fragment);
        }
        return options;
    }

    private static void advance(Map<CubeCoverPosition, CubeCoverStep> arrivals, CubeCoverPosition position,
                                CubeCoverStep previous, long point, long next,
                                ExactCubeFragment first, ExactCubeFragment second, Predicate<ExactCubeFragment> own) {
        long a = first == null ? position.first() : first.interval().end();
        long b = second == null ? position.second() : second.interval().end();
        long covered = a >= next && b >= next ? next - point : 0;
        long sameQuery = first != null && first == second && own.test(first) ? a - point : 0;
        int reads = (first == null ? 0 : 1) + (second == null || second == first ? 0 : 1);
        var step = new CubeCoverStep(previous, first, second, previous.coveredSeconds() + covered,
                previous.ownSeconds() + sameQuery, previous.reads() + reads);
        var arrival = new CubeCoverPosition(Math.max(next, a), Math.max(next, b));
        if (step.preferredTo(arrivals.get(arrival))) arrivals.put(arrival, step);
    }

    /** Emit one residual for each maximal gap, including partial endpoints. */
    private static List<CubeCoverEdge> cover(CubeCoverStep best, CubeInterval window, boolean first) {
        var edges = new ArrayList<CubeCoverEdge>();
        long end = window.end();
        for (var step = best; step != null; step = step.previous()) {
            var fragment = first ? step.first() : step.second();
            if (fragment == null) continue;
            var interval = fragment.interval();
            if (interval.end() < end) edges.add(new CubeCoverEdge(new CubeInterval(interval.end(), end), null));
            edges.add(new CubeCoverEdge(interval, fragment));
            end = interval.start();
        }
        if (window.start() < end) edges.add(new CubeCoverEdge(new CubeInterval(window.start(), end), null));
        return List.copyOf(edges.reversed());
    }
}
