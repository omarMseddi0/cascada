package com.cascada.cache.application.model.query;

import com.cascada.cache.domain.model.cube.ExactCubeSource;

/** Resolved Delta and time-column identities for ordinary bucket reads and warming. */
public record BucketSourceBinding(ExactCubeSource source, String timeColumn) {}
