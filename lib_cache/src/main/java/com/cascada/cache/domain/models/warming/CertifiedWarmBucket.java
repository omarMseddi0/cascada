package com.cascada.cache.domain.models.warming;

import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.query.BucketCubeBinding;
import com.cascada.cache.domain.models.query.BucketSourceBinding;
import java.util.Optional;

/** Proof that identifies the source rows for an individual bucket write. */
public record CertifiedWarmBucket(BucketSourceBinding source, CubeInterval interval, String certificate,
                                  Optional<BucketCubeBinding> cubeBinding) { }
