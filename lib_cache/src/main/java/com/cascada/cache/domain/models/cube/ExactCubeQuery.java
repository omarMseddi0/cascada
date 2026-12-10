package com.cascada.cache.domain.models.cube;

import java.util.List;
import java.util.Map;
import java.util.Set;
import lombok.Builder;

/** A restricted, source-local aggregate recognized in translated SQL. */
@Builder
public record ExactCubeQuery(String path, String timeColumn, CubeInterval interval, String predicate,
                             Map<String, CubePredicateType> predicateTypes, List<CubeKeyFilter> keyFilters,
                             List<String> grain, Set<String> groupAliases, String input, Set<CubeMeasure> measures,
                             List<CubeProjection> projections, List<CubeSort> order, Integer limit,
                             String outerSql, String outerRelation) {
    public ExactCubeQuery {
        predicateTypes = Map.copyOf(predicateTypes);
        keyFilters = List.copyOf(keyFilters);
        grain = List.copyOf(grain);
        groupAliases = Set.copyOf(groupAliases);
        measures = Set.copyOf(measures);
        projections = List.copyOf(projections);
        order = List.copyOf(order);
    }

}
