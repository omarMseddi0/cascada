package com.cascada.cache.domain.ports.out;

import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.ExactCubeQuery;
import java.util.List;
import java.util.Optional;
import java.util.Set;

public interface ExactCubeSqlPort {
    Optional<ExactCubeQuery> recognize(String physicalSql);

    /** Source of an ordinary bucket query, provided its time bounds bind directly to that source. */
    default Optional<String> ordinarySource(String physicalSql) {
        return Optional.empty();
    }

    /** Append proof of the non-null population to an eligible SUM-only bucket. */
    String withSupportCount(String bucketSql, String input);

    default String stateStatement(ExactCubeQuery query, CubeInterval range, Set<CubeMeasure> measures) {
        return stateStatement(query, List.of(range), measures);
    }

    /** Disjoint gaps for the same measures, aggregated together in one physical statement. */
    String stateStatement(ExactCubeQuery query, List<CubeInterval> ranges, Set<CubeMeasure> measures);
}
