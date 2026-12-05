package com.cascada.cache.domain.models.query;

import com.cascada.cache.domain.models.cube.ExactCubeSource;

/** Resolved Delta and time-column identities for ordinary bucket reads and warming. */
public record BucketSourceBinding(ExactCubeSource source, String timeColumn) {}
