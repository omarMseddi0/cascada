package com.cascada.cache.application.service;

import com.cascada.cache.application.port.in.ExecuteCachedQueryUseCase;
import com.cascada.cache.application.port.in.ExecuteLogicalQueryUseCase;
import com.cascada.cache.application.port.out.LogicalSqlTranslatorPort;
import com.cascada.cache.application.port.out.QueryExecutorPort;
import com.cascada.cache.application.port.out.SqlCanonicalizerPort;
import com.cascada.cache.application.model.query.QueryResult;
import com.cascada.cache.application.service.cube.ExactCubeExecution;
import com.cascada.cache.application.service.cube.BucketSourceResolver;
import com.cascada.cache.domain.model.query.CanonicalQueryObject;
import com.cascada.cache.exception.UncacheableQueryException;
import java.util.Objects;
import java.util.Optional;

/** Translates logical SQL, canonicalizes it, and delegates the physical query to the cache use case. */
public final class ExecuteLogicalQueryService implements ExecuteLogicalQueryUseCase {

    private final LogicalSqlTranslatorPort translator;
    private final SqlCanonicalizerPort canonicalizer;
    private final ExecuteCachedQueryUseCase executeCachedQuery;
    private final QueryExecutorPort executor;
    private final ExactCubeExecution exactCube;
    private final BucketSourceResolver bucketSources;

    public ExecuteLogicalQueryService(LogicalSqlTranslatorPort translator,
                                     SqlCanonicalizerPort canonicalizer,
                                     ExecuteCachedQueryUseCase executeCachedQuery,
                                     QueryExecutorPort executor) {
        this(translator, canonicalizer, executeCachedQuery, executor, null);
    }

    public ExecuteLogicalQueryService(LogicalSqlTranslatorPort translator,
                                     SqlCanonicalizerPort canonicalizer,
                                     ExecuteCachedQueryUseCase executeCachedQuery,
                                     QueryExecutorPort executor, ExactCubeExecution exactCube) {
        this(translator, canonicalizer, executeCachedQuery, executor, exactCube, null);
    }

    public ExecuteLogicalQueryService(LogicalSqlTranslatorPort translator,
                                     SqlCanonicalizerPort canonicalizer,
                                     ExecuteCachedQueryUseCase executeCachedQuery,
                                     QueryExecutorPort executor, ExactCubeExecution exactCube,
                                     BucketSourceResolver bucketSources) {
        this.exactCube = exactCube;
        this.bucketSources = bucketSources;
        this.executor = Objects.requireNonNull(executor, "executor");
        this.translator = Objects.requireNonNull(translator, "translator");
        this.canonicalizer = Objects.requireNonNull(canonicalizer, "canonicalizer");
        this.executeCachedQuery = Objects.requireNonNull(executeCachedQuery, "executeCachedQuery");
    }

    @Override
    public QueryResult query(String logicalSql) {
        String physicalSql = translator.translateToPhysicalSql(logicalSql);
        var canonical = canonicalize(physicalSql);
        if (exactCube == null) return executeLegacy(physicalSql, canonical);
        return exactCube.execute(physicalSql, canonical, executeCachedQuery);
    }

    private Optional<CanonicalQueryObject> canonicalize(String physicalSql) {
        try {
            return Optional.of(canonicalizer.canonicalize(physicalSql));
        } catch (UncacheableQueryException unsupported) {
            return Optional.empty();
        }
    }

    private QueryResult executeLegacy(String physicalSql, Optional<CanonicalQueryObject> canonical) {
        if (bucketSources != null && canonical.filter(executeCachedQuery::permitsBucketReads).isPresent()
                && bucketSources.hasNonIntegralTime(physicalSql)) {
            return new QueryResult(executor.execute(physicalSql), false);
        }
        return canonical.map(executeCachedQuery::execute)
                .orElseGet(() -> new QueryResult(executor.execute(physicalSql), false));
    }
}
