package com.cascada.cache.domain.ports.out;

import com.cascada.cache.domain.models.cube.CubeColumns;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubePopulation;
import com.cascada.cache.domain.models.frame.ResultFrame;
import java.time.Duration;
import java.util.List;

public interface PublishExactCubePort {
    /** True only while the payload, manifest and its posting memberships still exist. */
    boolean isPublished(String key);

    /** Atomically writes the ordinary bucket and adds metadata that references that same value. */
    default boolean storeBucket(String key, ResultFrame frame, Duration ttl, String generation, CubePopulation population,
                                CubeInterval interval, List<String> grain, String averageAlias) {
        return storeBucket(key, frame, ttl, generation, population, interval, grain, CubeColumns.average(averageAlias), "");
    }

    boolean storeBucket(String key, ResultFrame frame, Duration ttl, String generation, CubePopulation population,
                        CubeInterval interval, List<String> grain, CubeColumns columns, String sourceCertificate);
}
