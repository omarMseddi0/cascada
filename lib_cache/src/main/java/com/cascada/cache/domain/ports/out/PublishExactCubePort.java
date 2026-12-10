package com.cascada.cache.domain.ports.out;

import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubePopulation;
import java.time.Duration;
import java.util.List;

public interface PublishExactCubePort {
    /** Atomically writes the ordinary bucket and adds metadata that references that same value. */
    default boolean storeBucket(String key, ResultFrame frame, Duration ttl, String generation, CubePopulation population,
                                CubeInterval interval, List<String> grain, String averageAlias) {
        return storeBucket(key, frame, ttl, generation, population, interval, grain, averageAlias, "");
    }

    boolean storeBucket(String key, ResultFrame frame, Duration ttl, String generation, CubePopulation population,
                        CubeInterval interval, List<String> grain, String averageAlias, String sourceCertificate);
}
