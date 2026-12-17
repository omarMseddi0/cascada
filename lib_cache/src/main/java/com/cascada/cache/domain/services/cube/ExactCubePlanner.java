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
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TreeSet;

/** Finds the cheapest cover, pricing a shared read or scan once when the two covers advance together. */
public final class ExactCubePlanner {
    private ExactCubePlanner() {}

    public static Optional<ExactCubePlan> select(ExactCubeQuery query, CubePopulation population,
                                                 List<ExactCubeFragment> candidates, long bucketSeconds) {
        var requiredMeasures = query.measures().stream().sorted().toList();
        if (requiredMeasures.isEmpty()) {
            return Optional.empty();
        }
        long end = query.interval().end();
        var intervalBoundaries = new TreeSet<Long>();
        intervalBoundaries.add(end);

        // Equal measure sets over the same interval can use the cheapest verified fragment.
        // Keep distinct measure sets so a shared read is still available to the optimizer.
        var fragmentsByStart = new HashMap<Long, Map<CubeInterval, Map<Set<CubeMeasure>, ExactCubeFragment>>>();
        var standalone = EnumSet.noneOf(CubeMeasure.class);
        for (var fragment : candidates) {
            QueryCancellation.requireCurrentActive();
            if (!ExactCubePlanChecker.compatible(query, population, fragment, bucketSeconds)
                    || Collections.disjoint(fragment.measures(), query.measures())) {
                continue;
            }
            if (fragment.measures().size() == 1) standalone.addAll(fragment.measures());
            var interval = fragment.interval();
            intervalBoundaries.add(interval.start());
            intervalBoundaries.add(interval.end());
            fragmentsByStart.computeIfAbsent(interval.start(), ignored -> new HashMap<>())
                    .computeIfAbsent(interval, ignored -> new HashMap<>())
                    .merge(fragment.measures(), fragment,
                            (existing, candidate) -> fragmentCost(existing) <= fragmentCost(candidate)
                                    ? existing : candidate);
        }
        if (fragmentsByStart.isEmpty()) {
            return Optional.empty();
        }

        // If either measure is only available in shared reads, its cheapest
        // cover supplies the other measure at no additional cost.
        // With no interior boundary, a scan for one measure can supply both.
        // Merge overlapping scans and drop the now redundant reads. Every remaining
        // interval then uses either one shared fragment or two independent fragments.
        if (requiredMeasures.size() == 1 || !standalone.containsAll(requiredMeasures)
                || fragmentsByStart.values().stream().flatMap(byInterval -> byInterval.keySet().stream())
                        .allMatch(interval -> intervalBoundaries.higher(interval.start()) == interval.end())) {
            return sharedCover(query, population, bucketSeconds, requiredMeasures, intervalBoundaries, fragmentsByStart);
        }
        long start = query.interval().start();
        var initial = new CubeCoverStep(new CubeCoverPosition(start, start), null, null, 0);
        var cheapestStepByPosition = new HashMap<CubeCoverPosition, CubeCoverStep>();
        var queue = new PriorityQueue<>(Comparator.comparingDouble(CubeCoverStep::cost));
        cheapestStepByPosition.put(initial.position(), initial);
        queue.add(initial);
        double directCost = scanCost(query.interval(), bucketSeconds);
        while (!queue.isEmpty()) {
            QueryCancellation.requireCurrentActive();
            var step = queue.remove();
            var position = step.position();
            if (cheapestStepByPosition.get(position) != step) {
                continue;
            }
            long firstCursor = position.first();
            long secondCursor = position.second();
            if (firstCursor == end && secondCursor == end) {
                var plan = materialize(step, requiredMeasures);
                return ExactCubePlanChecker.valid(query, population, plan, bucketSeconds)
                        ? Optional.of(plan) : Optional.empty();
            }
            long earlierCursor = Math.min(firstCursor, secondCursor);
            for (var group : fragmentsByStart.getOrDefault(earlierCursor, Map.of()).values()) {
                for (var fragment : group.values()) {
                    advance(step, new CubeCoverEdge(fragment.interval(), fragment), requiredMeasures,
                            fragmentCost(fragment), directCost, cheapestStepByPosition, queue);
                }
            }
            for (long stop : intervalBoundaries.tailSet(earlierCursor, false)) {
                var interval = new CubeInterval(earlierCursor, stop);
                double cost = scanCost(interval, bucketSeconds);
                if (step.cost() + cost >= directCost) {
                    break;
                }
                advance(step, new CubeCoverEdge(interval, null), requiredMeasures,
                        cost, directCost, cheapestStepByPosition, queue);
            }
        }
        return Optional.empty();
    }

    /**
     * Every scan costs one submission plus its width. Extending two scans to the
     * same later endpoint adds the same cost to both, so only the best origin
     * needs to survive. Keep every candidate read, including overlapping spans.
     */
    private static Optional<ExactCubePlan> sharedCover(
            ExactCubeQuery query, CubePopulation population, long bucketSeconds,
            List<CubeMeasure> required, TreeSet<Long> boundaries,
            Map<Long, Map<CubeInterval, Map<Set<CubeMeasure>, ExactCubeFragment>>> fragments) {
        long start = query.interval().start();
        var initial = new CubeCoverStep(new CubeCoverPosition(start, start), null, null, 0);
        var arrivals = new HashMap<Long, CubeCoverStep>();
        CubeCoverStep scanOrigin = initial;
        boundaries.add(start);
        for (long point : boundaries) {
            QueryCancellation.requireCurrentActive();
            var best = point == start ? initial : arrivals.remove(point);
            if (point != start) {
                long origin = scanOrigin.position().first();
                double distance = (double) (point - origin) / bucketSeconds;
                double scanPrice = scanOrigin.cost() + (1 + distance);
                if (best == null || scanPrice < best.cost()) {
                    var scan = new CubeCoverEdge(new CubeInterval(origin, point), null);
                    best = new CubeCoverStep(new CubeCoverPosition(point, point), scanOrigin, scan, scanPrice);
                }
                if (best.cost() < scanOrigin.cost() + distance) scanOrigin = best;
            }
            if (point == query.interval().end()) {
                if (best.cost() >= scanCost(query.interval(), bucketSeconds)) return Optional.empty();
                var plan = materialize(best, required);
                return ExactCubePlanChecker.valid(query, population, plan, bucketSeconds)
                        ? Optional.of(plan) : Optional.empty();
            }
            for (var group : fragments.getOrDefault(point, Map.of()).values()) {
                if (required.size() == 2) {
                    var first = group.get(Set.of(required.getFirst()));
                    var second = group.get(Set.of(required.getLast()));
                    if (first != null && second != null) {
                        offerPair(arrivals, best, first, second);
                    }
                }
                for (var fragment : group.values()) {
                    if (!fragment.measures().containsAll(required)) continue;
                    long end = fragment.interval().end();
                    double cost = best.cost() + fragmentCost(fragment);
                    var previous = arrivals.get(end);
                    if (previous == null || cost < previous.cost()) {
                        var read = new CubeCoverEdge(fragment.interval(), fragment);
                        arrivals.put(end, new CubeCoverStep(new CubeCoverPosition(end, end), best, read, cost));
                    }
                }
            }
        }
        throw new IllegalStateException("missing query endpoint");
    }

    private static void offerPair(Map<Long, CubeCoverStep> arrivals, CubeCoverStep origin,
                                  ExactCubeFragment first, ExactCubeFragment second) {
        var interval = first.interval();
        long end = interval.end();
        double firstCost = origin.cost() + fragmentCost(first);
        double cost = firstCost + fragmentCost(second);
        var previous = arrivals.get(end);
        if (previous != null && previous.cost() <= cost) return;

        var halfway = new CubeCoverStep(new CubeCoverPosition(end, interval.start()), origin,
                new CubeCoverEdge(interval, first), firstCost);
        arrivals.put(end, new CubeCoverStep(new CubeCoverPosition(end, end), halfway,
                new CubeCoverEdge(interval, second), cost));
    }

    private static void advance(CubeCoverStep step, CubeCoverEdge edge, List<CubeMeasure> requiredMeasures,
                                double edgeCost, double directCost,
                                Map<CubeCoverPosition, CubeCoverStep> cheapestStepByPosition,
                                PriorityQueue<CubeCoverStep> queue) {
        double cost = step.cost() + edgeCost;
        if (cost >= directCost) {
            return;
        }
        var position = step.position();
        long start = edge.interval().start();
        long end = edge.interval().end();
        var fragment = edge.fragment();
        boolean first = position.first() == start
                && (fragment == null || fragment.measures().contains(requiredMeasures.getFirst()));
        boolean second = position.second() == start
                && (fragment == null || fragment.measures().contains(requiredMeasures.getLast()));

        // A shared edge can occur only when both paths are at its start. Advancing
        // the earlier path first preserves the option to share at the next meeting point.
        if (first) {
            offer(new CubeCoverPosition(end, position.second()), step, edge, cost, cheapestStepByPosition, queue);
        }
        if (second) {
            offer(new CubeCoverPosition(position.first(), end), step, edge, cost, cheapestStepByPosition, queue);
        }
        if (first && second) {
            offer(new CubeCoverPosition(end, end), step, edge, cost, cheapestStepByPosition, queue);
        }
    }

    private static void offer(CubeCoverPosition position, CubeCoverStep step, CubeCoverEdge edge, double cost,
                              Map<CubeCoverPosition, CubeCoverStep> cheapestStepByPosition,
                              PriorityQueue<CubeCoverStep> queue) {
        var incumbent = cheapestStepByPosition.get(position);
        if (incumbent != null && incumbent.cost() <= cost) {
            return;
        }
        var next = new CubeCoverStep(position, step, edge, cost);
        cheapestStepByPosition.put(position, next);
        queue.add(next);
    }

    private static ExactCubePlan materialize(CubeCoverStep end, List<CubeMeasure> requiredMeasures) {
        var first = new ArrayList<CubeCoverEdge>();
        var second = new ArrayList<CubeCoverEdge>();
        for (var step = end; step.previous() != null; step = step.previous()) {
            var previous = step.previous().position();
            if (step.position().first() != previous.first()) {
                first.add(step.edge());
            }
            if (step.position().second() != previous.second()) {
                second.add(step.edge());
            }
        }
        var covers = new EnumMap<CubeMeasure, List<CubeCoverEdge>>(CubeMeasure.class);
        covers.put(requiredMeasures.getFirst(), List.copyOf(first.reversed()));
        if (requiredMeasures.size() == 2) {
            covers.put(requiredMeasures.getLast(), List.copyOf(second.reversed()));
        }
        return new ExactCubePlan(Map.copyOf(covers));
    }

    // Relative to the fixed cost of submitting one Spark scan.
    private static double fragmentCost(ExactCubeFragment fragment) {
        return 0.02 + fragment.compressedBytes() / (64.0 * 1024 * 1024)
                + fragment.decodedBytes() / (8.0 * 1024 * 1024) + fragment.rows() / 1_000_000.0;
    }

    private static double scanCost(CubeInterval interval, long bucketSeconds) {
        return 1 + (double) (interval.end() - interval.start()) / bucketSeconds;
    }
}
