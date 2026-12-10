package com.cascada.cache.domain.ports.out;

import com.cascada.cache.domain.models.cube.CubeColumnType;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.ExactCubeSource;
import com.cascada.cache.domain.models.query.BucketSourceBinding;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Ordinary current-data execution and metadata used to validate bucket reuse. */
public interface LatestQueryExecutorPort extends QueryExecutorPort {
    Optional<ExactCubeSource> currentSource(String registeredPath, String accessScope);

    /** Fingerprints of the current source rows that can contribute to each complete interval. */
    default Map<CubeInterval, String> certifyBuckets(ExactCubeSource source, String timeColumn,
                                                     List<CubeInterval> intervals) {
        return Map.of();
    }

    /** Execute ordinary SQL and attest that its planned Delta scan matches the bucket certificate. */
    default Optional<ResultFrame> executeBucket(String physicalSql, BucketSourceBinding source,
                                               CubeInterval interval, String certificate) {
        return Optional.empty();
    }

    default ResultFrame executeWithAggregate(String physicalSql, String relation, ResultFrame frame, List<CubeColumnType> types) {
        throw new UnsupportedOperationException("executor does not support typed aggregate relations");
    }
}
