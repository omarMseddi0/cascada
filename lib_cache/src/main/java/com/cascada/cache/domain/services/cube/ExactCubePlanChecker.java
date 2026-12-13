package com.cascada.cache.domain.services.cube;

import com.cascada.cache.domain.models.cube.CubeColumnType;
import com.cascada.cache.domain.models.query.ExactCubePlan;
import com.cascada.cache.domain.models.cube.ExactCubeFragment;
import com.cascada.cache.domain.models.cube.CubePopulation;
import com.cascada.cache.domain.models.cube.ExactCubeQuery;
import com.cascada.cache.domain.models.cube.CubeInterval;
import java.util.HashMap;
import java.util.HashSet;

final class ExactCubePlanChecker {
    private ExactCubePlanChecker() {}

    static boolean compatible(ExactCubeQuery query, CubePopulation population, ExactCubeFragment fragment, long width) {
        return (fragment.population().equals(population) || narrowed(query, population, fragment))
                && !fragment.measures().isEmpty()
                && query.interval().contains(fragment.interval()) && aligned(fragment.interval(), width)
                && fragment.grain().containsAll(query.grain())
                && new HashSet<>(fragment.grain()).size() == fragment.grain().size()
                && fragment.grain().stream().allMatch(key -> validKeyType(population.source().types().get(key)))
                && fragment.rows() >= 0
                && fragment.compressedBytes() > 0
                && fragment.decodedBytes() > 0;
    }

    static boolean mayNarrow(ExactCubeQuery query, CubePopulation population) {
        return !query.keyFilters().isEmpty() && query.keyFilters().stream().allMatch(filter -> {
            CubeColumnType type = population.source().types().get(filter.column());
            return switch (filter.operator()) {
                case STRING_EQUALS -> type == CubeColumnType.STRING;
                case IS_NULL, IS_NOT_NULL -> validKeyType(type);
                default -> validIntegralKeyType(type);
            };
        });
    }

    private static boolean narrowed(ExactCubeQuery query, CubePopulation population, ExactCubeFragment fragment) {
        return mayNarrow(query, population) && fragment.population().equals(unfiltered(population))
                && query.keyFilters().stream().allMatch(filter -> fragment.grain().contains(filter.column()));
    }

    static CubePopulation unfiltered(CubePopulation population) {
        return new CubePopulation(population.source(), population.timeColumn(), "", population.input());
    }

    static boolean aligned(CubeInterval interval, long width) {
        return interval.start() % width == 0 && interval.end() % width == 0;
    }

    static boolean validKeyType(CubeColumnType type) {
        return type == CubeColumnType.STRING || validIntegralKeyType(type);
    }

    private static boolean validIntegralKeyType(CubeColumnType type) {
        return type != null && type.isIntegral();
    }

    static boolean valid(ExactCubeQuery query, CubePopulation population, ExactCubePlan plan, long width) {
        if (!query.measures().equals(plan.covers().keySet())) {
            return false;
        }
        var reads = new HashMap<String, ExactCubeFragment>();
        for (var entry : plan.covers().entrySet()) {
            long cursor = query.interval().start();
            for (var edge : entry.getValue()) {
                if (edge.interval().start() != cursor || !query.interval().contains(edge.interval())) {
                    return false;
                }
                cursor = edge.interval().end();
                var fragment = edge.fragment();
                if (fragment == null) {
                    continue;
                }
                if (!compatible(query, population, fragment, width) || !fragment.interval().equals(edge.interval())
                        || !fragment.measures().contains(entry.getKey())) {
                    return false;
                }
                var previous = reads.putIfAbsent(fragment.generation(), fragment);
                if (previous != null && !previous.equals(fragment)) {
                    return false;
                }
            }
            if (cursor != query.interval().end()) {
                return false;
            }
        }
        return !reads.isEmpty();
    }
}
