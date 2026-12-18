package com.cascada.cache.domain.services.query;

import com.cascada.cache.domain.ports.in.CachedQueryOperations;
import com.cascada.cache.domain.ports.in.ExecuteCachedQueryUseCase;
import com.cascada.cache.domain.ports.in.ExecuteLogicalQueryUseCase;
import com.cascada.cache.domain.ports.out.LogicalSqlTranslatorPort;
import com.cascada.cache.domain.ports.out.QueryExecutorPort;
import com.cascada.cache.domain.ports.out.SqlCanonicalizerPort;
import com.cascada.cache.domain.models.query.QueryResult;
import com.cascada.cache.domain.services.cube.ExactCubeExecution;
import com.cascada.cache.domain.services.cube.BucketSourceResolver;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.exceptions.UncacheableQueryException;
import java.util.Objects;
import java.util.Optional;

/** Translates logical SQL, canonicalizes it, and delegates the physical query to the cache use case. */
public final class ExecuteLogicalQueryService implements ExecuteLogicalQueryUseCase {

    private final LogicalSqlTranslatorPort translator;
    private final SqlCanonicalizerPort canonicalizer;
    private final ExecuteCachedQueryUseCase executeCachedQuery;
    private final Optional<CachedQueryOperations> cachedQueryOperations;
    private final QueryExecutorPort executor;
    private final Optional<ExactCubeExecution> exactCube;
    private final Optional<BucketSourceResolver> bucketSources;

    public ExecuteLogicalQueryService(LogicalSqlTranslatorPort translator,
                                     SqlCanonicalizerPort canonicalizer,
                                     ExecuteCachedQueryUseCase executeCachedQuery,
                                     QueryExecutorPort executor) {
        this(translator, canonicalizer, executeCachedQuery, null, executor, null, null);
    }

    public ExecuteLogicalQueryService(LogicalSqlTranslatorPort translator,
                                     SqlCanonicalizerPort canonicalizer,
                                     CachedQueryOperations cachedQueries,
                                     QueryExecutorPort executor, ExactCubeExecution exactCube,
                                     BucketSourceResolver bucketSources) {
        this(translator, canonicalizer, cachedQueries, cachedQueries, executor, exactCube, bucketSources);
    }

    private ExecuteLogicalQueryService(LogicalSqlTranslatorPort translator,
                                      SqlCanonicalizerPort canonicalizer,
                                      ExecuteCachedQueryUseCase executeCachedQuery,
                                      CachedQueryOperations cachedQueryOperations,
                                      QueryExecutorPort executor, ExactCubeExecution exactCube,
                                      BucketSourceResolver bucketSources) {
        this.cachedQueryOperations = Optional.ofNullable(cachedQueryOperations);
        this.exactCube = Optional.ofNullable(exactCube);
        this.bucketSources = Optional.ofNullable(bucketSources);
        this.executor = Objects.requireNonNull(executor, "executor");
        this.translator = Objects.requireNonNull(translator, "translator");
        this.canonicalizer = Objects.requireNonNull(canonicalizer, "canonicalizer");
        this.executeCachedQuery = Objects.requireNonNull(executeCachedQuery, "executeCachedQuery");
    }

    @Override
    public QueryResult query(String logicalSql) {
        String physicalSql = translator.translateToPhysicalSql(logicalSql);
        var canonical = canonicalize(physicalSql);
        if (exactCube.isPresent()) {
            return exactCube.orElseThrow().execute(physicalSql, canonical, cachedQueryOperations.orElseThrow());
        }
        return executeOrdinaryQuery(physicalSql, canonical);
    }

    private Optional<CanonicalQueryObject> canonicalize(String physicalSql) {
        try {
            return Optional.of(canonicalizer.canonicalize(physicalSql));
        } catch (UncacheableQueryException unsupported) {
            return Optional.empty();
        }
    }

    private QueryResult executeOrdinaryQuery(String physicalSql, Optional<CanonicalQueryObject> canonical) {
        return canonical.map(query -> bucketSources.isEmpty() ? executeCachedQuery.execute(query)
                : cachedQueryOperations.orElseThrow().executeWithReuseCheck(query,
                        () -> !bucketSources.orElseThrow().hasNonIntegralTime(physicalSql)))
                .orElseGet(() -> new QueryResult(executor.execute(physicalSql), false));
    }
}
