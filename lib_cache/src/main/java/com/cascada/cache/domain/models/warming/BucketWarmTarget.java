package com.cascada.cache.domain.models.warming;

import com.cascada.cache.domain.models.time.TimeRange;
import java.util.Optional;

public record BucketWarmTarget(String key, TimeRange range, Optional<CertifiedWarmBucket> certification) { }
