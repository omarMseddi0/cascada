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
        boolean canShareEveryRead = requiredMeasures.size() == 2;
        for (var fragment : candidates) {
            QueryCancellation.requireCurrentActive();
            if (!ExactCubePlanChecker.compatible(query, population, fragment, bucketSeconds)
                    || Collections.disjoint(fragment.measures(), query.measures())) {
                continue;
            }
            canShareEveryRead &= fragment.measures().containsAll(query.measures());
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

        boolean needsTwoCovers = requiredMeasures.size() == 2;
        long start = query.interval().start();
        var initial = new CubeCoverStep(new CubeCoverPosition(start, needsTwoCovers ? start : end), null, null, 0);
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
                    advance(step, new CubeCoverEdge(fragment.interval(), fragment), requiredMeasures, canShareEveryRead,
                            fragmentCost(fragment), directCost, cheapestStepByPosition, queue);
                }
            }
            for (long stop : intervalBoundaries.tailSet(earlierCursor, false)) {
                var interval = new CubeInterval(earlierCursor, stop);
                double cost = scanCost(interval, bucketSeconds);
                if (step.cost() + cost >= directCost) {
                    break;
                }
                advance(step, new CubeCoverEdge(interval, null), requiredMeasures, canShareEveryRead,
                        cost, directCost, cheapestStepByPosition, queue);
            }
        }
        return Optional.empty();
    }

    private static void advance(CubeCoverStep step, CubeCoverEdge edge, List<CubeMeasure> requiredMeasures,
                                boolean canShareEveryRead, double edgeCost, double directCost,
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
        boolean second = requiredMeasures.size() == 2 && position.second() == start
                && (fragment == null || fragment.measures().contains(requiredMeasures.getLast()));

        // A shared edge can occur only when both paths are at its start. Advancing
        // the earlier path first preserves the option to share at the next meeting point.
        // If every edge supplies both measures, mirroring either path cannot cost more than their union.
        if (!canShareEveryRead && first) {
            offer(new CubeCoverPosition(end, position.second()), step, edge, cost, cheapestStepByPosition, queue);
        }
        if (!canShareEveryRead && second) {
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
