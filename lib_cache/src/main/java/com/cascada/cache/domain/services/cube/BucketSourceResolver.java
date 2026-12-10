package com.cascada.cache.domain.services.cube;

import com.cascada.cache.domain.models.cube.CubeColumnType;
import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.models.query.BucketSourceBinding;
import com.cascada.cache.domain.ports.out.ExactCubeSqlPort;
import com.cascada.cache.domain.ports.out.LatestQueryExecutorPort;
import com.cascada.cache.domain.models.cube.ExactCubeSource;
import java.util.Optional;
import java.util.logging.Logger;

/** Resolves the physical clock column before the cache rewrites ordinary SQL time bounds. */
public final class BucketSourceResolver {
    private static final Logger LOGGER = Logger.getLogger(BucketSourceResolver.class.getName());
    private final ExactCubeSqlPort sql;
    private final LatestQueryExecutorPort executor;
    private final String accessScope;
    private final String timeColumn;

    public BucketSourceResolver(ExactCubeSqlPort sql, LatestQueryExecutorPort executor,
                                String accessScope, String timeColumn) {
        this.sql = sql;
        this.executor = executor;
        this.accessScope = accessScope;
        this.timeColumn = timeColumn;
    }

    Optional<ExactCubeSource> observe(String path) {
        try {
            return executor.currentSource(path, accessScope);
        } catch (RuntimeException unavailable) {
            QueryCancellation.rethrowIfCancelled(unavailable);
            LOGGER.fine(() -> "Bucket source metadata unavailable: " + unavailable.getClass().getSimpleName());
            return Optional.empty();
        }
    }

    public boolean hasNonIntegralTime(String physicalSql) {
        return sql.ordinarySource(physicalSql).flatMap(this::observe)
                .map(source -> !source.types().getOrDefault(timeColumn, CubeColumnType.OTHER).isIntegral())
                .orElse(false);
    }

    Optional<BucketSourceBinding> certifiedSource(ExactCubeSource source) {
        return source.types().get(timeColumn) == CubeColumnType.LONG
                ? Optional.of(new BucketSourceBinding(source, timeColumn)) : Optional.empty();
    }
}
