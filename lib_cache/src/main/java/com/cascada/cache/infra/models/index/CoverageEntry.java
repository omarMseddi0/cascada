package com.cascada.cache.infra.models.index;

import com.cascada.cache.domain.models.index.BucketCoverageBitmap;

public record CoverageEntry(BucketCoverageBitmap bitmap, long bytes) { }
