package com.cascada.cache.domain.services;

import com.cascada.cache.domain.ports.in.ExecuteCachedQueryUseCase;
import com.cascada.cache.domain.ports.in.WarmCacheUseCase;
import com.cascada.cache.domain.ports.out.QueryExecutorPort;
import com.cascada.cache.domain.models.query.QueryResult;
import com.cascada.cache.domain.models.query.ExactCubeTrace;
import com.cascada.cache.domain.models.query.BucketSourceBinding;
import com.cascada.cache.domain.services.hashing.QueryHashGenerator;
import com.cascada.cache.domain.services.safety.SafetyRuleRegistry;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.safety.BypassReason;
import com.cascada.cache.domain.models.safety.CacheConfiguration;
import com.cascada.identity.domain.models.QueryHash;
import java.util.List;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.logging.Logger;

/** Applies cache eligibility rules, records warming demand, and runs the physical query. */
public final class ExecuteCachedQueryService implements ExecuteCachedQueryUseCase {

    private static final Logger LOGGER = Logger.getLogger(ExecuteCachedQueryService.class.getName());
    private final SafetyRuleRegistry safetyRuleRegistry;
    private final CacheConfiguration cacheConfiguration;
    private final QueryHashGenerator queryHashGenerator;
    private final CacheExecutionEngine cacheExecutionEngine;
    private final QueryExecutorPort queryExecutor;
    private final Optional<WarmCacheUseCase> warmer;

    public ExecuteCachedQueryService(SafetyRuleRegistry safetyRuleRegistry, CacheConfiguration cacheConfiguration,
                                     QueryHashGenerator queryHashGenerator,
                                     CacheExecutionEngine cacheExecutionEngine,
                                     QueryExecutorPort queryExecutor) {
        this(safetyRuleRegistry, cacheConfiguration, queryHashGenerator, cacheExecutionEngine, queryExecutor, null);
    }

    public ExecuteCachedQueryService(SafetyRuleRegistry safetyRuleRegistry, CacheConfiguration cacheConfiguration,
                                     QueryHashGenerator queryHashGenerator,
                                     CacheExecutionEngine cacheExecutionEngine,
                                     QueryExecutorPort queryExecutor, WarmCacheUseCase warmer) {
        this.safetyRuleRegistry = safetyRuleRegistry;
        this.cacheConfiguration = cacheConfiguration;
        this.queryHashGenerator = queryHashGenerator;
        this.cacheExecutionEngine = cacheExecutionEngine;
        this.queryExecutor = queryExecutor;
        this.warmer = Optional.ofNullable(warmer);
    }

    @Override
    public QueryResult execute(CanonicalQueryObject canonicalObject) {
        return executeWithReuseCheck(canonicalObject, () -> true);
    }

    @Override
    public QueryResult executeWithReuseCheck(CanonicalQueryObject canonicalObject, BooleanSupplier permitsReuse) {
        List<BypassReason> bypassReasons = safetyRuleRegistry.findAllBypassReasons(canonicalObject, cacheConfiguration);
        if (!bypassReasons.isEmpty()) {
            if (safetyRuleRegistry.permitsWarming(bypassReasons, cacheConfiguration)) {
                recordForWarming(canonicalObject);
            }
            return new QueryResult(queryExecutor.execute(canonicalObject.originalPhysicalSql()), false);
        }
        QueryHash queryHash = recordForWarming(canonicalObject);
        return cacheExecutionEngine.executeResult(canonicalObject, queryHash, null, permitsReuse);
    }

    @Override
    public QueryResult executeCertified(CanonicalQueryObject query, BucketSourceBinding source) {
        if (!permitsBucketReads(query)) {
            return new QueryResult(queryExecutor.execute(query.originalPhysicalSql()), false);
        }
        return cacheExecutionEngine.executeResult(query, queryHash(query), source);
    }

    @Override
    public Optional<QueryResult> tryReadComplete(CanonicalQueryObject canonicalObject) {
        var answer = tryReadComplete(canonicalObject, null);
        if (answer.isPresent()) observeDemand(canonicalObject);
        return answer;
    }

    @Override
    public Optional<QueryResult> tryReadComplete(CanonicalQueryObject canonicalObject, BucketSourceBinding source) {
        if (!permitsBucketReads(canonicalObject)) {
            return Optional.empty();
        }
        QueryHash queryHash = queryHash(canonicalObject);
        return cacheExecutionEngine.tryReadComplete(canonicalObject, queryHash, source).map(frame ->
            new QueryResult(frame, true,
                    new ExactCubeTrace("same-query-cache", "complete-bucket-coverage", List.of(), List.of(), null, 0)));
    }

    @Override
    public void observeDemand(CanonicalQueryObject query) {
        if (safetyRuleRegistry.permitsWarming(safetyRuleRegistry.findAllBypassReasons(query, cacheConfiguration),
                cacheConfiguration)) recordForWarming(query);
    }

    @Override
    public boolean permitsBucketReads(CanonicalQueryObject query) {
        return safetyRuleRegistry.findAllBypassReasons(query, cacheConfiguration).isEmpty();
    }

    private QueryHash queryHash(CanonicalQueryObject canonicalObject) {
        return queryHashGenerator.generateQueryHash(canonicalObject, cacheConfiguration.fixedStepSeconds());
    }

    private QueryHash recordForWarming(CanonicalQueryObject canonicalObject) {
        QueryHash queryHash = queryHash(canonicalObject);
        recordForWarming(queryHash, canonicalObject);
        return queryHash;
    }

    private void recordForWarming(QueryHash queryHash, CanonicalQueryObject canonicalObject) {
        if (warmer.isEmpty()) return;
        try {
            warmer.orElseThrow().recordQuery(queryHash, canonicalObject);
        } catch (RuntimeException observationFailure) {
            // Warming demand is advisory, so a popularity outage cannot break query service.
            LOGGER.warning("could not record warming observation for query hash " + queryHash + " ("
                    + observationFailure.getClass().getSimpleName() + ")");
        }
    }
}
