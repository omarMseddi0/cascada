package com.cascada.cache.domain.services.query;

import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.models.cube.CubeWindowObservation;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.merge.AggregateFunction;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.ports.out.BucketCachePort;
import com.cascada.cache.domain.services.cube.CubeShapeCatalog;
import com.cascada.cache.domain.services.time.TimeBucketCalculator;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Looks up and publishes complete window answers against the cache's mutation revision. */
final class WholeWindowCubeReuse {
    private final BucketCachePort cache;
    private final Optional<CubeShapeCatalog> catalog;
    private final TimeBucketCalculator buckets;
    private final Clock clock;

    WholeWindowCubeReuse(BucketCachePort cache, CubeShapeCatalog catalog, TimeBucketCalculator buckets, Clock clock) {
        this.cache = cache;
        this.catalog = Optional.ofNullable(catalog);
        this.buckets = buckets;
        this.clock = clock;
    }

    Optional<CubeWindowObservation> observe(CanonicalQueryObject query) {
        if (catalog.isEmpty() || query.metadata().isTimeSeries() || query.postProcessing().hasLimit()
                || query.postProcessing().hasOrderBy() || !query.metadata().compositeAliases().isEmpty()
                || query.metadata().measureAggregates().containsValue(AggregateFunction.AVERAGE)) {
            return Optional.empty();
        }
        Optional<String> revision;
        try {
            revision = Objects.requireNonNull(cache.revision());
        } catch (RuntimeException unavailable) {
            QueryCancellation.rethrowIfCancelled(unavailable);
            return Optional.empty();
        }
        return revision.map(value -> new CubeWindowObservation(query.timeRange(), CubeShapeCatalog.shapeOf(query), value, query.bucketLayout()));
    }

    Optional<ResultFrame> findAnswer(CubeWindowObservation observation) {
        try {
            var answer = catalog.orElseThrow().tryAnswer(observation.window(), observation.shape(), observation.revision());
            if (answer.isPresent() && isCurrent(observation)) return answer.map(observation.layout()::restore);
        } catch (RuntimeException unavailable) {
            QueryCancellation.rethrowIfCancelled(unavailable);
        }
        return Optional.empty();
    }

    void rememberAnswer(CubeWindowObservation observation, ResultFrame answer, List<String> dependencies) {
        if (observation.window().endTimestampSeconds() >= buckets.currentBucketStart(clock.instant().getEpochSecond())) return;
        try {
            Optional<Duration> timeToLive = dependencies.isEmpty() ? Optional.empty()
                    : cache.remainingTimeToLive(dependencies);
            if (!dependencies.isEmpty() && timeToLive.isEmpty()) return;
            if (isCurrent(observation)) {
                catalog.orElseThrow().register(observation.window(), observation.shape(),
                        observation.layout().store(answer), observation.revision(), timeToLive);
            }
        } catch (RuntimeException unavailable) {
            QueryCancellation.rethrowIfCancelled(unavailable);
        }
    }

    private boolean isCurrent(CubeWindowObservation observation) {
        return cache.revision().filter(observation.revision()::equals).isPresent();
    }
}
