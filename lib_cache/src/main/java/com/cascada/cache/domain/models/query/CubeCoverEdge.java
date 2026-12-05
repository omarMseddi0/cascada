package com.cascada.cache.domain.models.query;

import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.ExactCubeFragment;

/** A complete fragment edge or a Spark residual when the fragment is absent. */
public record CubeCoverEdge(CubeInterval interval, ExactCubeFragment fragment) {}
