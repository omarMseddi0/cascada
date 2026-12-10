package com.cascada.cache.domain.models.cube;

import lombok.Builder;

@Builder
public record CubeSort(String label, boolean descending, boolean nullsFirst) {}
