package com.cascada.cache.domain.models.cube;

import com.cascada.cache.domain.models.query.BucketLayout;
import com.cascada.cache.domain.models.time.TimeRange;

/** Shape and cache revision observed together for one query window. */
public record CubeWindowObservation(TimeRange window, QueryShape shape, String revision, BucketLayout layout) { }
