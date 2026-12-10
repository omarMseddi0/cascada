package com.cascada.cache.domain.models.cube;

import java.util.Map;
import lombok.Builder;

/** Delta table identity and SQL metadata required to match compatible bucket shapes. */
@Builder
public record ExactCubeSource(String path, String tableId, String schema,
                              String semantics, String accessScope, Map<String, CubeColumnType> types, boolean groupByAliases) {
    public ExactCubeSource {
        types = Map.copyOf(types);
    }
}
