package com.cascada.cache.domain.models.query;

import com.cascada.cache.domain.models.cube.CubePopulation;
import java.util.List;

/** Provenance for an ordinary AVG bucket whose original ingredients can serve another shape. */
public record BucketCubeBinding(CubePopulation population, List<String> grain, String averageAlias) {}
