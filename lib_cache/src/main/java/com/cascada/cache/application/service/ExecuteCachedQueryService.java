package com.cascada.cache.application.service;

import com.cascada.cache.application.port.in.ExecuteCachedQueryUseCase;
import com.cascada.cache.application.port.in.WarmCacheUseCase;
import com.cascada.cache.application.port.out.QueryExecutorPort;
import com.cascada.cache.application.model.query.QueryResult;
import com.cascada.cache.application.model.query.ExactCubeTrace;
import com.cascada.cache.application.model.query.BucketSourceBinding;
import com.cascada.cache.application.service.hashing.QueryHashGenerator;
import com.cascada.cache.application.service.safety.SafetyRuleRegistry;
import com.cascada.cache.domain.model.query.CanonicalQueryObject;
import com.cascada.cache.domain.safety.BypassReason;
import com.cascada.cache.domain.model.safety.CacheConfiguration;
import com.cascada.identity.domain.model.QueryHash;
import java.util.List;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.logging.Logger;

/**
 * The application entry point ported from {@code cache_manager.py}'s handle-query flow: evaluate the
 * safety guardrails; on a bypass run the physical SQL directly on Spark; otherwise compute the logic
 * hash and run the {@link CacheExecutionEngine}.
 *
 * <p>The RL policy (plan §8.6) will later sit between the safety decision and the engine, but it can
 * only choose <em>within</em> the safe set this use case already enforces.
 */
public final class ExecuteCachedQueryService implements ExecuteCachedQueryUseCase {

    private static final Logger LOGGER = Logger.getLogger(ExecuteCachedQueryService.class.getName());
    private final SafetyRuleRegistry safetyRuleRegistry;
    private final CacheConfiguration cacheConfiguration;
    private final QueryHashGenerator queryHashGenerator;
    private final CacheExecutionEngine cacheExecutionEngine;
    private final QueryExecutorPort sparkExecutor;
    private final WarmCacheUseCase warmer;

    public ExecuteCachedQueryService(SafetyRuleRegistry safetyRuleRegistry, CacheConfiguration cacheConfiguration,
                                     QueryHashGenerator queryHashGenerator,
                                     CacheExecutionEngine cacheExecutionEngine,
                                     QueryExecutorPort sparkExecutor) {
        this(safetyRuleRegistry, cacheConfiguration, queryHashGenerator, cacheExecutionEngine, sparkExecutor, null);
    }

    public ExecuteCachedQueryService(SafetyRuleRegistry safetyRuleRegistry, CacheConfiguration cacheConfiguration,
                                     QueryHashGenerator queryHashGenerator,
                                     CacheExecutionEngine cacheExecutionEngine,
                                     QueryExecutorPort sparkExecutor, WarmCacheUseCase warmer) {
        this.safetyRuleRegistry = safetyRuleRegistry;
        this.cacheConfiguration = cacheConfiguration;
        this.queryHashGenerator = queryHashGenerator;
        this.cacheExecutionEngine = cacheExecutionEngine;
        this.sparkExecutor = sparkExecutor;
        this.warmer = warmer;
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
            return new QueryResult(sparkExecutor.execute(canonicalObject.originalPhysicalSql()), false);
        }
        QueryHash queryHash = recordForWarming(canonicalObject);
        return cacheExecutionEngine.executeResult(canonicalObject, queryHash, null, permitsReuse);
    }

    @Override
    public QueryResult executeCertified(CanonicalQueryObject query, BucketSourceBinding source) {
        if (!permitsBucketReads(query)) {
            return new QueryResult(sparkExecutor.execute(query.originalPhysicalSql()), false);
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
        if (warmer != null) {
            try {
                warmer.recordQuery(queryHash, canonicalObject);
            } catch (RuntimeException observationFailure) {
                // Warming/popularity state is an optional hint. Its outage cannot break query service.
                LOGGER.warning("could not record warming observation for query hash " + queryHash + " ("
                        + observationFailure.getClass().getSimpleName() + ")");
            }
        }
    }
}
