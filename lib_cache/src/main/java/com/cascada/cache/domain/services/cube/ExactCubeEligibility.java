package com.cascada.cache.domain.services.cube;

import com.cascada.cache.domain.models.cube.CubeColumnType;
import com.cascada.cache.domain.models.cube.ExactCubeQuery;
import com.cascada.cache.domain.models.cube.ExactCubeSource;
import java.util.Optional;

/** Shared rules for composing a cube answer and publishing a bucket that can contribute to one. */
final class ExactCubeEligibility {
    private ExactCubeEligibility() { }

    static Optional<String> rejection(ExactCubeQuery query, ExactCubeSource source, long nowSeconds) {
        var interval = query.interval();
        if (interval.end() > nowSeconds) {
            return Optional.of("window-ends-in-future");
        }
        CubeColumnType inputType = source.types().get(query.input());
        if (source.types().get(query.timeColumn()) != CubeColumnType.LONG
                || inputType == null || !inputType.isIntegral() || inputType == CubeColumnType.LONG) {
            return Optional.of("unproven-integral-type");
        }
        for (var predicate : query.predicateTypes().entrySet()) {
            if (!predicate.getValue().accepts(source.types().get(predicate.getKey()))) {
                return Optional.of("unproven-predicate-type");
            }
        }
        if (!query.groupAliases().isEmpty() && (!source.groupByAliases()
                || query.groupAliases().stream().anyMatch(alias ->
                    source.types().keySet().stream().anyMatch(alias::equalsIgnoreCase)))) {
            return Optional.of("unproven-group-alias");
        }
        if (query.grain().stream().anyMatch(name -> !ExactCubePlanChecker.validKeyType(source.types().get(name)))) {
            return Optional.of("unproven-group-key-type");
        }
        return Optional.empty();
    }
}
