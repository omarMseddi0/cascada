package com.cascada.cache.domain.models.query;

import com.cascada.cache.domain.models.cube.CubeMeasure;
import java.util.List;
import java.util.Map;

public record ExactCubePlan(Map<CubeMeasure, List<CubeCoverEdge>> covers) {
}
