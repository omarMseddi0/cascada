package com.cascada.cache.domain.services.cube;

import com.cascada.cache.domain.models.cube.CubeColumns;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeOperation;
import com.cascada.cache.domain.models.cube.CubePopulation;
import com.cascada.cache.domain.models.cube.ExactCubeSource;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.query.BucketCubeBinding;
import com.cascada.cache.domain.models.query.BucketSourceBinding;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.warming.CertifiedWarmBucket;
import com.cascada.cache.domain.ports.out.ExactCubeSqlPort;
import com.cascada.cache.domain.ports.out.LatestQueryExecutorPort;
import com.cascada.cache.domain.ports.out.PublishExactCubePort;
import java.time.Clock;
import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Optional;

/** Certifies warmed buckets before publication and indexes supported aggregate state. */
public final class CertifiedBucketWarming {
    private final ExactCubeSqlPort sql;
    private final PublishExactCubePort publisher;
    private final LatestQueryExecutorPort executor;
    private final BucketSourceResolver sources;
    private final Clock clock;

    public CertifiedBucketWarming(ExactCubeSqlPort sql, PublishExactCubePort publisher, LatestQueryExecutorPort executor,
                                  BucketSourceResolver sources, Clock clock) {
        this.sql = sql;
        this.publisher = publisher;
        this.executor = executor;
        this.sources = sources;
        this.clock = clock;
    }

    /** Index only states whose grain and measure columns are present in the stored frame. */
    public Optional<BucketCubeBinding> bindWarmBucket(CanonicalQueryObject canonical, ExactCubeSource source) {
        var recognized = sql.recognize(canonical.physicalSql());
        if (recognized.isEmpty()) return Optional.empty();
        var query = recognized.get();
        if (query.outerSql() != null || !query.groupAliases().isEmpty()) return Optional.empty();
        var layout = canonical.bucketLayout();
        if (!query.grain().stream().allMatch(key -> query.projections().stream()
                .anyMatch(p -> p.operation() == CubeOperation.KEY && p.column().equals(key)
                        && layout.storedLabel(p.label()).equals(key)))) {
            return Optional.empty();
        }
        if (!query.path().equals(source.path())
                || ExactCubeEligibility.rejection(query, source, clock.instant().getEpochSecond()).isPresent()) {
            return Optional.empty();
        }
        var measures = new EnumMap<CubeOperation, String>(CubeOperation.class);
        for (var projection : query.projections()) {
            measures.putIfAbsent(projection.operation(), layout.storedLabel(projection.label()));
        }
        CubeColumns columns = measures.containsKey(CubeOperation.AVG)
                ? CubeColumns.average(measures.get(CubeOperation.AVG))
                : new CubeColumns(measures.get(CubeOperation.SUM),
                        measures.getOrDefault(CubeOperation.COUNT, CubeColumns.SUPPORT_COUNT));
        return Optional.of(new BucketCubeBinding(
                CubePopulation.builder()
                        .source(source)
                        .timeColumn(query.timeColumn())
                        .predicate(query.predicate())
                        .input(query.input())
                        .build(),
                query.grain(), columns));
    }

    public Optional<BucketSourceBinding> warmSource(String physicalSql) {
        return sql.ordinarySource(physicalSql).flatMap(sources::observe).flatMap(sources::certifiedSource);
    }

    public Optional<CertifiedWarmBucket> certifyWarmBucket(BucketSourceBinding source, CubeInterval interval,
                                                           Optional<BucketCubeBinding> binding) {
        return certificate(source, interval).map(proof -> new CertifiedWarmBucket(source, interval, proof, binding));
    }

    private Optional<String> certificate(BucketSourceBinding source, CubeInterval interval) {
        return Optional.ofNullable(executor.certifyBuckets(source.source(), source.timeColumn(), List.of(interval))
                .get(interval));
    }

    public Optional<ResultFrame> computeBucket(String sql, CertifiedWarmBucket bucket) {
        String projection = bucket.cubeBinding()
                .filter(binding -> binding.columns().count().equals(CubeColumns.SUPPORT_COUNT))
                .map(binding -> this.sql.withSupportCount(sql, binding.population().input()))
                .orElse(sql);
        var frame = executor.executeBucket(projection, bucket.source(), bucket.interval(), bucket.certificate());
        if (frame.isEmpty()) return frame;
        return certificate(bucket.source(), bucket.interval()).filter(bucket.certificate()::equals).isPresent()
                ? frame : Optional.empty();
    }

    public boolean isPublished(String key) {
        return publisher.isPublished(key);
    }

    public boolean publishCubeBucket(String key, ResultFrame frame, Duration ttl, String generation,
                                     CertifiedWarmBucket bucket) {
        var binding = bucket.cubeBinding().orElseThrow();
        return publisher.storeBucket(key, frame, ttl, generation, binding.population(),
                bucket.interval(), binding.grain(), binding.columns(), bucket.certificate());
    }
}
