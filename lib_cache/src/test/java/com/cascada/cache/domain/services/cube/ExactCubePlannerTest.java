package com.cascada.cache.domain.services.cube;

import com.cascada.cache.domain.models.query.ExactCubePlan;
import com.cascada.cache.domain.models.query.CubeCoverEdge;
import com.cascada.cache.domain.models.cube.CubeColumnType;
import com.cascada.cache.domain.models.cube.ExactCubeFragment;
import com.cascada.cache.domain.models.cube.CubePopulation;
import com.cascada.cache.domain.models.cube.ExactCubeQuery;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.ExactCubeSource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.Test;

import static com.cascada.cache.domain.models.cube.CubeMeasure.COUNT;
import static com.cascada.cache.domain.models.cube.CubeMeasure.SUM;
import static org.assertj.core.api.Assertions.assertThat;

final class ExactCubePlannerTest {
    private static final CubePopulation POPULATION = new CubePopulation(
            new ExactCubeSource("path", "table", "schema", "semantics", "scope",
                    Map.of("region", CubeColumnType.STRING, "device", CubeColumnType.LONG), true), "ts", "", "amount");
    private static final CubeInterval WINDOW = new CubeInterval(0, 9);

    @Test void isolatedCachedBucketSplitsPhysicalScansEvenForLargePayloads() {
        var grain = List.of("region");
        var both = Set.of(SUM, COUNT);
        var query = query(both, grain, new CubeInterval(0, 4));
        var island = fragment("island", 1, 2, grain, both, Integer.MAX_VALUE);
        var last = fragment("last", 3, 4, grain, both, 10);
        var plan = ExactCubePlanner.select(query, POPULATION, List.of(island, last), 1).orElseThrow();
        assertThat(plan.covers().get(SUM)).containsExactly(
                new CubeCoverEdge(new CubeInterval(0, 1), null), new CubeCoverEdge(island.interval(), island),
                new CubeCoverEdge(new CubeInterval(2, 3), null), new CubeCoverEdge(last.interval(), last));
        assertThat(plan.covers().get(COUNT)).isEqualTo(plan.covers().get(SUM));
    }

    @Test void mixedCatalogCanBridgeManyHolesWithoutLosingMeasureCoverage() {
        var grain = List.of("region");
        var both = Set.of(SUM, COUNT);
        var query = query(both, grain, new CubeInterval(0, 2048));
        var candidates = new ArrayList<ExactCubeFragment>();
        for (int day = 0; day < 2048; day++) {
            candidates.add(fragment("count-" + day, day, day + 1, grain, Set.of(COUNT), 1));
            if (day % 4 != 1) candidates.add(fragment("pair-" + day, day, day + 1, grain, both, 20));
        }
        Collections.shuffle(candidates, new Random(883));
        var plan = ExactCubePlanner.select(query, POPULATION, candidates, 1).orElseThrow();
        assertThat(ExactCubePlanChecker.valid(query, POPULATION, plan, 1)).isTrue();
        assertThat(plan.covers().get(SUM)).isEqualTo(plan.covers().get(COUNT));
        assertThat(plan.covers().get(SUM)).filteredOn(edge -> edge.fragment() == null).hasSize(512);
    }

    @Test void independentCoverageAndSharedReadReuse() {
        var sum = fragment("sum", 0, 6, List.of("region", "device"), Set.of(SUM), 80);
        var count = fragment("count", 0, 9, List.of("region"), Set.of(COUNT), 20);
        var query = query(Set.of(SUM, COUNT), List.of("region"), WINDOW);
        var selection = ExactCubePlanner.select(query, POPULATION, List.of(sum, count, sum), 1).orElseThrow();
        assertThat(selection.covers().get(SUM)).containsExactly(
                new CubeCoverEdge(new CubeInterval(0, 6), sum), new CubeCoverEdge(new CubeInterval(6, 9), null));
        assertThat(selection.covers().get(COUNT)).containsExactly(new CubeCoverEdge(WINDOW, count));
        assertThat(ExactCubePlanChecker.valid(query, POPULATION, selection, 1)).isTrue();

        var a = fragment("a", 0, 9, List.of("region"), Set.of(SUM), 10);
        var b = fragment("b", 0, 9, List.of("region"), Set.of(COUNT), 10);
        var combined = fragment("ab", 0, 9, List.of("region"), Set.of(SUM, COUNT), 100);
        var shared = ExactCubePlanner.select(query, POPULATION, List.of(a, b, combined), 1).orElseThrow();
        assertThat(shared.covers().values()).containsOnly(List.of(new CubeCoverEdge(WINDOW, combined)));
    }

    @Test void rejectsInvalidCoverageAndIncompatibleNearMatches() {
        var query = query(Set.of(SUM), List.of("region"), WINDOW);
        var head = fragment("head", 0, 6, List.of("region"), Set.of(SUM), 10);
        var overlap = fragment("overlap", 5, 9, List.of("region"), Set.of(SUM), 10);
        var unsplittable = fragment("whole", 0, 10, List.of("region"), Set.of(SUM), 10);
        assertThat(ExactCubePlanChecker.valid(query, POPULATION, new ExactCubePlan(Map.of(
                SUM, List.of(new CubeCoverEdge(head.interval(), head), new CubeCoverEdge(overlap.interval(), overlap)))), 1)).isFalse();
        assertThat(ExactCubePlanChecker.valid(query, POPULATION, new ExactCubePlan(Map.of(
                SUM, List.of(new CubeCoverEdge(head.interval(), head)))), 1)).isFalse();
        assertThat(ExactCubePlanner.select(query, POPULATION, List.of(unsplittable), 1)).isEmpty();
        assertThat(ExactCubePlanner.select(query(Set.of(SUM), List.of("region", "device"), WINDOW),
                POPULATION, List.of(head), 1)).isEmpty();
        var wrong = new CubePopulation(POPULATION.source(), "ts", "device IS NOT NULL", "amount");
        assertThat(ExactCubePlanner.select(query, wrong, List.of(head), 1)).isEmpty();
        assertThat(ExactCubePlanner.select(query, POPULATION, List.of(head), 3)).isPresent();
        assertThat(ExactCubePlanner.select(query, POPULATION, List.of(head), 4)).isEmpty();
    }

    @Test void acceptsPartialSparkEdgesButRejectsPartialBucketPayloads() {
        var request = new CubeInterval(1, 39);
        var query = query(Set.of(SUM), List.of("region"), request);
        var middle = fragment("middle", 10, 30, List.of("region"), Set.of(SUM), 10);
        var plan = ExactCubePlanner.select(query, POPULATION, List.of(middle), 10).orElseThrow();
        assertThat(plan.covers().get(SUM)).containsExactly(
                new CubeCoverEdge(new CubeInterval(1, 10), null),
                new CubeCoverEdge(middle.interval(), middle),
                new CubeCoverEdge(new CubeInterval(30, 39), null));
        assertThat(ExactCubePlanChecker.valid(query, POPULATION, plan, 10)).isTrue();
        var partialBucket = fragment("partial", 1, 10, List.of("region"), Set.of(SUM), 10);
        var invalid = new ExactCubePlan(Map.of(SUM, List.of(
                new CubeCoverEdge(partialBucket.interval(), partialBucket),
                new CubeCoverEdge(middle.interval(), middle),
                new CubeCoverEdge(new CubeInterval(30, 39), null))));
        assertThat(ExactCubePlanChecker.valid(query, POPULATION, invalid, 10)).isFalse();
    }

    @Test void singleIngredientPlansMatchExhaustiveIntervalCovers() {
        var random = new Random(640_025);
        var window = new CubeInterval(0, 4);
        var query = query(Set.of(SUM), List.of("region"), window);
        for (int iteration = 0; iteration < 80; iteration++) {
            var candidates = new ArrayList<ExactCubeFragment>();
            for (int start = 0; start < 4; start++) {
                for (int end = start + 1; end <= 4; end++) {
                    if (random.nextBoolean()) candidates.add(fragment(start + "-" + end, start, end,
                            List.of("region"), Set.of(SUM), random.nextInt(1, 1000)));
                }
            }
            long expected = exhaustive(candidates, 0);
            long actual = ExactCubePlanner.select(query, POPULATION, candidates, 1)
                    .map(plan -> missing(plan.covers().get(SUM))).orElse(4L);
            assertThat(actual).as("oracle iteration %d", iteration).isEqualTo(expected);
        }
    }

    @Test void jointCoverMatchesExhaustiveOracleAcrossEveryThreeBucketCatalog() {
        var window = new CubeInterval(0, 3);
        var query = query(Set.of(SUM, COUNT), List.of("region"), window);
        var intervals = new ArrayList<CubeInterval>();
        for (long start = 0; start < 3; start++) {
            for (long end = start + 1; end <= 3; end++) intervals.add(new CubeInterval(start, end));
        }
        int catalogs = 1 << (intervals.size() * 2);
        for (int layout = 0; layout < catalogs; layout++) {
            var fragments = new ArrayList<ExactCubeFragment>();
            for (int i = 0; i < intervals.size(); i++) {
                int mask = (layout >> (i * 2)) & 3;
                if (mask == 0) continue;
                var interval = intervals.get(i);
                var measures = mask == 3 ? Set.of(SUM, COUNT) : Set.of(mask == 1 ? SUM : COUNT);
                int bytes = 1 + ((layout * 19 + i * 3) % 23) * 851_447;
                fragments.add(fragment("f-" + i, interval.start(), interval.end(), List.of("region"), measures, bytes));
            }
            long expected = 3;
            for (var first : allCovers(fragments, SUM, 0)) {
                for (var second : allCovers(fragments, COUNT, 0)) {
                    expected = Math.min(expected, uncoveredDays(first, second));
                }
            }
            var plan = ExactCubePlanner.select(query, POPULATION, fragments, 1);
            long actual = plan.map(selected -> uncoveredDays(selected.covers().get(SUM), selected.covers().get(COUNT)))
                    .orElse(3L);
            assertThat(actual).as("catalog %s", layout).isEqualTo(expected);
        }
    }

    private static List<List<CubeCoverEdge>> allCovers(List<ExactCubeFragment> fragments, CubeMeasure measure, long start) {
        if (start == 3) return List.of(List.of());
        var edges = new ArrayList<CubeCoverEdge>();
        for (long end = start + 1; end <= 3; end++) edges.add(new CubeCoverEdge(new CubeInterval(start, end), null));
        for (var fragment : fragments) {
            if (fragment.interval().start() == start && fragment.measures().contains(measure)) {
                edges.add(new CubeCoverEdge(fragment.interval(), fragment));
            }
        }
        var covers = new ArrayList<List<CubeCoverEdge>>();
        for (var edge : edges) {
            for (var remaining : allCovers(fragments, measure, edge.interval().end())) {
                var cover = new ArrayList<CubeCoverEdge>();
                cover.add(edge);
                cover.addAll(remaining);
                covers.add(cover);
            }
        }
        return covers;
    }

    private static long missing(List<CubeCoverEdge> edges) {
        return edges.stream().filter(edge -> edge.fragment() == null)
                .mapToLong(edge -> edge.interval().end() - edge.interval().start()).sum();
    }

    // Independent oracle for a three-day window. Any missing ingredient requires a scan.
    private static long uncoveredDays(List<CubeCoverEdge> first, List<CubeCoverEdge> second) {
        var days = new java.util.HashSet<Long>();
        for (var cover : List.of(first, second)) {
            for (var edge : cover) {
                if (edge.fragment() != null) continue;
                for (long day = edge.interval().start(); day < edge.interval().end(); day++) days.add(day);
            }
        }
        return days.size();
    }

    @Test void simultaneousAndSeparateMeasuresMatchEveryCoverAcrossThreeDays() {
        var grain = List.of("region");
        var query = query(Set.of(SUM, COUNT), grain, new CubeInterval(0, 3));
        var measures = List.of(Set.of(SUM), Set.of(COUNT), Set.of(SUM, COUNT));
        for (int layout = 0; layout < 512; layout++) {
            var candidates = new ArrayList<ExactCubeFragment>();
            for (int bit = 0; bit < 9; bit++) {
                if ((layout & (1 << bit)) == 0) continue;
                int day = bit / 3;
                int bytes = 1 + ((layout * 17 + bit * 7) % 23) * 650_003;
                candidates.add(fragment("f" + bit, day, day + 1, grain, measures.get(bit % 3), bytes));
            }
            long expected = 3;
            for (var sums : allCovers(candidates, SUM, 0)) {
                for (var counts : allCovers(candidates, COUNT, 0)) {
                    expected = Math.min(expected, uncoveredDays(sums, counts));
                }
            }
            var actual = ExactCubePlanner.select(query, POPULATION, candidates, 1)
                    .map(plan -> uncoveredDays(plan.covers().get(SUM), plan.covers().get(COUNT))).orElse(3L);
            assertThat(actual).as("catalog %s", layout).isEqualTo(expected);
        }
    }

    @Test void independentDailyFragmentsPreserveBothMeasuresAcrossFourYears() {
        var candidates = new ArrayList<ExactCubeFragment>();
        var grain = List.of("region");
        for (int day = 0; day < 1460; day++) {
            candidates.add(fragment("sum" + day, day, day + 1, grain, Set.of(SUM), 10));
            candidates.add(fragment("count" + day, day, day + 1, grain, Set.of(COUNT), 10));
        }
        var query = query(Set.of(SUM, COUNT), grain, new CubeInterval(0, 1460));
        var plan = ExactCubePlanner.select(query, POPULATION, candidates, 1).orElseThrow();
        for (var measure : query.measures()) {
            assertThat(plan.covers().get(measure)).hasSize(1460)
                    .allMatch(edge -> edge.fragment().measures().equals(Set.of(measure)));
        }
    }

    @Test void denseMillionDescriptorInputCanUseACover() {
        var fragment = fragment("dense", 0, 9, List.of("region"), Set.of(SUM), 10);
        var dense = Collections.nCopies(1_000_000, fragment);
        var query = query(Set.of(SUM), List.of("region"), WINDOW);
        var plan = ExactCubePlanner.select(query, POPULATION, dense, 1).orElseThrow();
        assertThat(plan.covers().get(SUM)).containsExactly(new CubeCoverEdge(WINDOW, fragment));
    }

    @Test void sharedCoverCanReadPastTheFormerCandidateAndFragmentCutoffs() {
        var candidates = new ArrayList<ExactCubeFragment>();
        for (int day = 0; day < 96; day++) {
            candidates.add(fragment("day-" + day, day, day + 1, List.of("region"), Set.of(SUM, COUNT), 10));
        }
        var query = query(Set.of(SUM, COUNT), List.of("region"), new CubeInterval(0, 96));
        var plan = ExactCubePlanner.select(query, POPULATION, candidates, 1).orElseThrow();
        assertThat(plan.covers().get(SUM)).hasSize(96).isEqualTo(plan.covers().get(COUNT));
        assertThat(plan.covers().get(SUM).stream().map(CubeCoverEdge::fragment)).containsExactlyElementsOf(candidates);
    }

    private static long exhaustive(List<ExactCubeFragment> candidates, long start) {
        if (start == 4) return 0;
        long best = 1 + exhaustive(candidates, start + 1);
        for (var candidate : candidates) {
            if (candidate.interval().start() == start)
                best = Math.min(best, exhaustive(candidates, candidate.interval().end()));
        }
        return best;
    }

    @Test void ownBucketWinsIndependentlyOfPayloadSizeAndDiscoveryOrder() {
        var grain = List.of("region");
        var query = query(Set.of(SUM), grain, WINDOW);
        var own = fragment("z", 0, 9, grain, Set.of(SUM), Integer.MAX_VALUE);
        var other = fragment("a", 0, 9, grain, Set.of(SUM), 1);
        for (var input : List.of(List.of(own, other), List.of(other, own))) {
            var plan = ExactCubePlanner.select(query, POPULATION, input, 1, own::equals).orElseThrow();
            assertThat(plan.covers().get(SUM)).containsExactly(new CubeCoverEdge(WINDOW, own));
            assertThat(ExactCubePlanner.select(query, POPULATION, input, 1).orElseThrow()
                    .covers().get(SUM)).containsExactly(new CubeCoverEdge(WINDOW, other));
        }
    }

    private static ExactCubeQuery query(Set<CubeMeasure> measures, List<String> grain, CubeInterval interval) {
        return new ExactCubeQuery("path", "ts", interval, "", Map.of(), List.of(), grain, Set.of(), "amount", measures, List.of(), List.of(),
                null, null, null);
    }

    private static ExactCubeFragment fragment(String id, long start, long end, List<String> grain,
                                               Set<CubeMeasure> measures, int bytes) {
        return new ExactCubeFragment(id, POPULATION, new CubeInterval(start, end), grain, measures, 1, bytes, bytes, "");
    }
}
