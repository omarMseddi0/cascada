package com.cascada.cache.domain.models.cube;

import com.cascada.cache.domain.models.frame.ColumnType;
import java.util.List;
import java.util.Map;

public record CubeExpectedSchema(List<String> names, Map<String, ColumnType> types) {
}
