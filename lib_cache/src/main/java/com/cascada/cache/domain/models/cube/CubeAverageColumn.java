package com.cascada.cache.domain.models.cube;

import lombok.Builder;

@Builder
public record CubeAverageColumn(String alias, String sumColumn, String countColumn) {
}
