package com.cascada.cache.application.port.out;

import com.cascada.cache.domain.model.cube.ExactCubeQuery;
import com.cascada.cache.domain.model.cube.CubeInterval;
import com.cascada.cache.domain.model.cube.CubeMeasure;
import java.util.Set;
import java.util.Optional;

public interface ExactCubeSqlPort {
    Optional<ExactCubeQuery> recognize(String physicalSql);

    /** Source of an ordinary bucket query, provided its time bounds bind directly to that source. */
    default Optional<String> ordinarySource(String physicalSql) {
        return Optional.empty();
    }

    String stateStatement(ExactCubeQuery query, CubeInterval range, Set<CubeMeasure> measures);
}
