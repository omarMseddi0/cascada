package com.cascada.cache.application.service.cube;

import com.cascada.cache.application.execution.QueryCancellation;
import com.cascada.cache.application.model.query.BucketSourceBinding;
import com.cascada.cache.application.port.out.ExactCubeSqlPort;
import com.cascada.cache.application.port.out.LatestQueryExecutorPort;
import com.cascada.cache.domain.model.cube.ExactCubeSource;
import java.util.Optional;
import java.util.Set;
import java.util.logging.Logger;

/** Resolves the physical clock column before the cache rewrites ordinary SQL time bounds. */
public final class BucketSourceResolver {
    private static final Logger LOGGER = Logger.getLogger(BucketSourceResolver.class.getName());
    private static final Set<String> INTEGRAL = Set.of("bigint", "int", "smallint", "tinyint");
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
                .map(source -> !INTEGRAL.contains(source.types().getOrDefault(timeColumn, "")))
                .orElse(false);
    }

    Optional<BucketSourceBinding> certifiedSource(ExactCubeSource source) {
        return "bigint".equals(source.types().get(timeColumn))
                ? Optional.of(new BucketSourceBinding(source, timeColumn)) : Optional.empty();
    }
}
