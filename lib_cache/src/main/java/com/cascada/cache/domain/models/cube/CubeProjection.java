package com.cascada.cache.domain.models.cube;

import lombok.Builder;

@Builder
public record CubeProjection(CubeOperation operation, String column, String label) {}
