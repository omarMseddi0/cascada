package com.cascada.cache.domain.services;

import com.cascada.cache.infra.serialization.PortableFrameSerializer;
import com.cascada.cache.domain.ports.out.QueryPopularityPort;
import com.cascada.cache.domain.services.warming.WarmingQueue;
import com.cascada.cache.domain.models.frame.*;
import com.cascada.cache.domain.models.frame.ColumnType;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.hashing.HashComponents;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.query.PopularQuery;
import com.cascada.cache.domain.models.query.PostProcessing;
import com.cascada.cache.domain.models.query.QueryMetadata;
import com.cascada.cache.domain.models.time.TimeRange;
import com.cascada.cache.domain.models.query.*;
import com.cascada.cache.fixture.ValkeyTestDatabase;
import com.cascada.identity.domain.models.QueryHash;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = ValkeyTestDatabase.ENVIRONMENT_VARIABLE, matches = ".+")
class WarmingRetentionTest {

    @RegisterExtension
    final ValkeyTestDatabase valkey = new ValkeyTestDatabase();

    private static QueryHash hash(int number) { return QueryHash.of(String.format("%032x", number)); }
    @Test void concurrentObservationsAllowConsistentHashSnapshots() throws Exception {
        var backend = valkey.cache(new PortableFrameSerializer());
        var warmer = new WarmingOrchestrator(backend, sql -> ResultFrame.empty(), (sql, gap) -> sql,
                new WarmingQueue(256), valkey.popularity(), null, 86_400, 3, 256);
        CanonicalQueryObject query = new CanonicalQueryObject(
                HashComponents.of(List.of(), List.of("SUM(bytes)"), List.of()), new TimeRange(0, 86399),
                PostProcessing.none(), QueryMetadata.globalAggregate(), "SELECT 1", List.of("traffic"), List.of());
        List<QueryHash> hashes = java.util.stream.IntStream.range(0, 256).mapToObj(WarmingRetentionTest::hash).toList();
        var start = new java.util.concurrent.CountDownLatch(1);
        try (var workers = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var writer = workers.submit(() -> {
                start.await();
                for (QueryHash queryHash : hashes) warmer.recordQuery(queryHash, query);
                return null;
            });
            var reader = workers.submit(() -> {
                start.await();
                for (int snapshot = 0; snapshot < 4096; snapshot++) {
                    assertThat(warmer.knownQueryHashes().size()).isLessThanOrEqualTo(256);
                }
                return null;
            });
            start.countDown();
            writer.get();
            reader.get();
        }
        assertThat(warmer.knownQueryHashes()).containsExactlyElementsOf(hashes);
    }
    @Test void boundsVotesAndCanonicalHistory() {
        WarmingQueue queue = new WarmingQueue(2);
        for (int number = 1; number <= 3; number++) {
            queue.vote(hash(number));
        }
        assertThat(queue.consumeAll()).containsExactly(hash(2), hash(3));
        QueryPopularityPort stalePopularity = new QueryPopularityPort() {
            public void recordObservation(QueryHash query, String physicalSql) { }
            public long hitCount(QueryHash query) { return 0; }
            public List<PopularQuery> topByPopularity(int limit) {
                return List.of(new PopularQuery(hash(1), "SELECT 1"), new PopularQuery(hash(2), "SELECT 2"),
                        new PopularQuery(hash(3), "SELECT 3"));
            }
        };
        var backend = valkey.cache(new PortableFrameSerializer());
        var warmer = new WarmingOrchestrator(backend,
                sql -> ResultFrame.builder().column("n", ColumnType.LONG).row(1L).build(),
                (sql, gap) -> sql, new WarmingQueue(2), stalePopularity, null, 86_400, 3, 2);
        for (int number = 1; number <= 3; number++) warmer.recordQuery(hash(number), new CanonicalQueryObject(
                HashComponents.of(List.of(), List.of("SUM(bytes)"), List.of()), new TimeRange(0, 86399),
                PostProcessing.none(), QueryMetadata.globalAggregate(), "SELECT " + number, List.of("traffic"), List.of()));
        var report = warmer.warmCycle(0, 86399, false);
        assertThat(report.patternsWarmed()).isEqualTo(2);
        assertThat(backend.sizeReport().bucketCount()).isEqualTo(2);
    }
}
