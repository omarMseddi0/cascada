package com.cascada.cache.domain.models.cube;

import lombok.Builder;

/** Identity shared across independent aggregate families. */
@Builder
public record CubePopulation(ExactCubeSource source, String timeColumn, String predicate, String input) {}
